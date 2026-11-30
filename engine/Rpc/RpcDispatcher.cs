using System.Reflection;
using System.Text.Json;

namespace Acczite.Engine.Rpc;

/// <summary>
/// Calls a public method on an allow-listed service using JSON arguments keyed by parameter name.
/// This lets the UI reach the existing report and explorer services without one hand-written
/// endpoint per method.
/// </summary>
public static class RpcDispatcher
{
    private const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance;

    public static async Task<IResult> InvokeAsync(HttpContext ctx, string service, string method, RpcRegistry registry, IServiceScopeFactory scopes)
    {
        if (!registry.TryGet(service, out var serviceType))
            return Error(404, $"Unknown service '{service}'.");

        JsonElement args = default;
        if (ctx.Request.ContentLength is null or > 0)
        {
            try
            {
                using var doc = await JsonDocument.ParseAsync(ctx.Request.Body, cancellationToken: ctx.RequestAborted);
                args = doc.RootElement.Clone();
            }
            catch (JsonException)
            {
                if (ctx.Request.ContentLength is > 0) return Error(400, "Request body is not valid JSON.");
            }
        }

        await using var scope = scopes.CreateAsyncScope();
        var target = scope.ServiceProvider.GetRequiredService(serviceType);

        var candidates = target.GetType().GetMethods(Flags)
            .Where(m => !m.IsSpecialName && m.DeclaringType != typeof(object) && !m.IsGenericMethodDefinition
                        && string.Equals(m.Name, method, StringComparison.OrdinalIgnoreCase))
            .OrderByDescending(m => m.GetParameters().Length)
            .ToList();

        if (candidates.Count == 0)
            return Error(404, $"'{service}' has no method '{method}'.");

        object?[]? values = null;
        MethodInfo? chosen = null;
        string? bindError = null;
        foreach (var candidate in candidates)
        {
            if (TryBind(candidate, args, ctx.RequestAborted, out values, out bindError))
            {
                chosen = candidate;
                break;
            }
        }

        if (chosen is null)
            return Error(400, bindError ?? $"Arguments do not match '{service}.{method}'.");

        object? result;
        try
        {
            result = await UnwrapAsync(chosen.Invoke(target, values), chosen.ReturnType);
        }
        catch (TargetInvocationException tie) when (tie.InnerException is not null)
        {
            throw tie.InnerException;
        }

        // Serialise while the DI scope (and its DbContext) is still alive.
        var bytes = JsonSerializer.SerializeToUtf8Bytes(result, result?.GetType() ?? typeof(object), EngineJson.Options);
        return Results.Bytes(bytes, "application/json");
    }

    private static bool TryBind(MethodInfo method, JsonElement args, CancellationToken ct, out object?[]? values, out string? error)
    {
        var parameters = method.GetParameters();
        values = new object?[parameters.Length];
        error = null;

        var isObject = args.ValueKind == JsonValueKind.Object;
        var isArray = args.ValueKind == JsonValueKind.Array;
        var supplied = isObject
            ? args.EnumerateObject().ToDictionary(p => p.Name, p => p.Value, StringComparer.OrdinalIgnoreCase)
            : new Dictionary<string, JsonElement>(StringComparer.OrdinalIgnoreCase);

        if (isObject)
        {
            var unknown = supplied.Keys.FirstOrDefault(k => !parameters.Any(p => string.Equals(p.Name, k, StringComparison.OrdinalIgnoreCase)));
            if (unknown is not null)
            {
                error = $"'{method.Name}' has no parameter named '{unknown}'.";
                return false;
            }
        }

        var positional = 0;
        for (var i = 0; i < parameters.Length; i++)
        {
            var p = parameters[i];
            if (p.ParameterType == typeof(CancellationToken))
            {
                values[i] = ct;
                continue;
            }

            // The organisation always comes from the signed-in session, never from the caller,
            // so the UI cannot read another organisation's data by passing a different id.
            if (p.ParameterType == typeof(Guid) && IsOrganizationParameter(p.Name))
            {
                values[i] = Acczite20.Services.SessionManager.Instance.OrganizationId;
                continue;
            }

            JsonElement raw;
            bool has;
            if (isArray)
            {
                has = positional < args.GetArrayLength();
                raw = has ? args[positional] : default;
                positional++;
            }
            else
            {
                has = supplied.TryGetValue(p.Name ?? string.Empty, out raw);
            }

            if (has && raw.ValueKind != JsonValueKind.Null && raw.ValueKind != JsonValueKind.Undefined)
            {
                try
                {
                    values[i] = raw.Deserialize(p.ParameterType, EngineJson.Options);
                }
                catch (Exception ex) when (ex is JsonException or NotSupportedException or FormatException)
                {
                    error = $"Argument '{p.Name}' could not be read as {TypeNames.Friendly(p.ParameterType)}.";
                    return false;
                }
            }
            else if (p.HasDefaultValue)
            {
                values[i] = p.DefaultValue;
            }
            else if (has || !p.ParameterType.IsValueType || Nullable.GetUnderlyingType(p.ParameterType) is not null)
            {
                if (!has && !IsNullable(p))
                {
                    error = $"Missing argument '{p.Name}' for '{method.Name}'.";
                    return false;
                }
                values[i] = null;
            }
            else
            {
                error = $"Missing argument '{p.Name}' for '{method.Name}'.";
                return false;
            }
        }

        if (isArray && positional < args.GetArrayLength())
        {
            error = $"Too many arguments for '{method.Name}'.";
            return false;
        }

        return true;
    }

    private static bool IsOrganizationParameter(string? name) =>
        string.Equals(name, "orgId", StringComparison.OrdinalIgnoreCase)
        || string.Equals(name, "organizationId", StringComparison.OrdinalIgnoreCase);

    private static readonly NullabilityInfoContext Nullability = new();

    private static bool IsNullable(ParameterInfo p)
    {
        if (Nullable.GetUnderlyingType(p.ParameterType) is not null) return true;
        if (p.ParameterType.IsValueType) return false;
        lock (Nullability)
        {
            return Nullability.Create(p).WriteState == NullabilityState.Nullable;
        }
    }

    private static async Task<object?> UnwrapAsync(object? value, Type declared)
    {
        switch (value)
        {
            case null:
                return null;
            case Task task:
                await task.ConfigureAwait(false);
                return declared.IsGenericType ? task.GetType().GetProperty("Result")?.GetValue(task) : null;
            case ValueTask valueTask:
                await valueTask.ConfigureAwait(false);
                return null;
        }

        var type = value.GetType();
        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ValueTask<>))
        {
            var asTask = (Task)type.GetMethod("AsTask")!.Invoke(value, null)!;
            await asTask.ConfigureAwait(false);
            return asTask.GetType().GetProperty("Result")?.GetValue(asTask);
        }

        return value;
    }

    /// <summary>Machine-readable catalogue of everything callable, for UI development.</summary>
    public static object Describe(RpcRegistry registry, IServiceProvider root)
    {
        using var scope = root.CreateScope();
        return registry.All.Select(kv =>
        {
            Type concrete;
            try { concrete = scope.ServiceProvider.GetRequiredService(kv.Value).GetType(); }
            catch { concrete = kv.Value; }

            return new
            {
                service = kv.Key,
                methods = concrete.GetMethods(Flags)
                    .Where(m => !m.IsSpecialName && m.DeclaringType != typeof(object) && !m.IsGenericMethodDefinition)
                    .OrderBy(m => m.Name)
                    .Select(m => new
                    {
                        name = m.Name,
                        returns = TypeNames.Friendly(m.ReturnType),
                        parameters = m.GetParameters()
                            .Where(p => p.ParameterType != typeof(CancellationToken) && !(p.ParameterType == typeof(Guid) && IsOrganizationParameter(p.Name)))
                            .Select(p => new { name = p.Name, type = TypeNames.Friendly(p.ParameterType), optional = p.HasDefaultValue })
                    })
            };
        }).ToList();
    }

    private static IResult Error(int status, string message) => Results.Json(new { error = message }, EngineJson.Options, statusCode: status);
}

public static class TypeNames
{
    public static string Friendly(Type t)
    {
        if (t == typeof(void)) return "void";
        if (Nullable.GetUnderlyingType(t) is { } u) return Friendly(u) + "?";
        if (t.IsArray) return Friendly(t.GetElementType()!) + "[]";
        if (!t.IsGenericType) return t.Name;
        var name = t.Name[..t.Name.IndexOf('`')];
        var inner = string.Join(", ", t.GetGenericArguments().Select(Friendly));
        return name is "Task" or "ValueTask" ? inner : $"{name}<{inner}>";
    }
}
