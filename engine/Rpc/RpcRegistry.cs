namespace Acczite.Engine.Rpc;

/// <summary>
/// The explicit allow-list of services the UI may call through /rpc.
/// Nothing outside this list is reachable, whatever is registered in DI.
/// </summary>
public sealed class RpcRegistry
{
    private readonly Dictionary<string, Type> _services = new(StringComparer.OrdinalIgnoreCase);

    public RpcRegistry Add<T>(string? name = null) where T : class
    {
        _services[name ?? PublicName(typeof(T))] = typeof(T);
        return this;
    }

    public bool TryGet(string name, out Type type) => _services.TryGetValue(name, out type!);

    public IEnumerable<KeyValuePair<string, Type>> All => _services.OrderBy(kv => kv.Key);

    private static string PublicName(Type t)
    {
        var n = t.Name;
        return t.IsInterface && n.Length > 1 && n[0] == 'I' && char.IsUpper(n[1]) ? n[1..] : n;
    }
}
