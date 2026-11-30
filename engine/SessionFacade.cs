using System.Security.Cryptography;
using System.Text;
using Acczite20.Services;
using Acczite20.Services.Authentication;

namespace Acczite.Engine;

/// <summary>
/// Login / restore / logout, ported from StartupWindow, App.RestoreSession and MainWindow.
/// The JWT stays inside the engine; the UI only ever sees the snapshot below.
/// </summary>
public sealed class SessionFacade
{
    private readonly IAuthenticationService _auth;
    private readonly SessionPersistenceService _persistence;
    private readonly OrganizationContextService _orgContext;
    private readonly ConfigStore _config;
    private readonly BackgroundWork _background;
    private readonly IConfiguration _configuration;

    public SessionFacade(IAuthenticationService auth, SessionPersistenceService persistence, OrganizationContextService orgContext,
        ConfigStore config, BackgroundWork background, IConfiguration configuration, Licensing.LicenceService licence)
    {
        _licence = licence;
        _auth = auth;
        _persistence = persistence;
        _orgContext = orgContext;
        _config = config;
        _background = background;
        _configuration = configuration;
    }

    public object Snapshot()
    {
        var s = SessionManager.Instance;
        return new
        {
            isAuthenticated = s.IsAuthenticated,
            username = s.Username,
            authority = s.Authority,
            isTrialExpired = s.IsTrialExpired,
            organizationId = !string.IsNullOrEmpty(s.OrganizationObjectId)
                ? s.OrganizationObjectId
                : (s.OrganizationId != Guid.Empty ? s.OrganizationId.ToString() : null),
            organizationName = s.OrganizationName,
            permissions = s.Permissions.Select(p => new { sectionKey = p.SectionKey, actions = p.Actions }),
            apiBaseUrl = _configuration["ApiBaseUrl"] ?? "https://api.acczite.in",
            hasDatabaseConfig = _config.HasDbConfig,
            hasTallyConfig = _config.HasTallyConfig,
            databaseType = s.SelectedDatabaseType,
            isDatabaseConnected = s.IsConnected,
            isTallyConnected = s.IsTallyConnected,
            tallyCompanyName = s.TallyCompanyName,
            syncDirection = s.SyncDirection
        };
    }

    public async Task<object> LoginAsync(string identifier, string password)
    {
        var ok = await _auth.LoginAsync(identifier, password);
        if (ok) OnAuthenticated();
        return Snapshot();
    }

    public async Task<object> RestoreAsync(CancellationToken ct)
    {
        var session = SessionManager.Instance;
        if (!(session.IsAuthenticated && !string.IsNullOrWhiteSpace(session.JwtToken)))
        {
            var data = await _persistence.LoadSessionAsync();
            if (data is not null && !string.IsNullOrEmpty(data.Token))
            {
                session.JwtToken = data.Token;
                session.IsAuthenticated = true;
                session.Username = data.Username;
                session.Authority = data.Authority;
                session.IsTrialExpired = data.IsTrialExpired;

                if (Guid.TryParse(data.UserId, out var uid)) session.UserId = uid;
                session.UserObjectId = data.UserObjectId;

                if (Guid.TryParse(data.OrganizationId, out var oid))
                    session.OrganizationId = oid;
                else if (!string.IsNullOrWhiteSpace(data.OrganizationObjectId))
                    session.OrganizationId = ToDeterministicGuid(data.OrganizationObjectId);

                session.OrganizationObjectId = !string.IsNullOrWhiteSpace(data.OrganizationObjectId)
                    ? data.OrganizationObjectId
                    : (Guid.TryParse(data.OrganizationId, out _) ? string.Empty : data.OrganizationId);
                session.OrganizationName = string.IsNullOrWhiteSpace(data.OrganizationName) ? null : data.OrganizationName;

                try
                {
                    if (string.IsNullOrWhiteSpace(session.OrganizationObjectId))
                        session.OrganizationObjectId = _orgContext.ExtractOrganizationIdFromToken(session.JwtToken) ?? string.Empty;

                    if (string.IsNullOrWhiteSpace(session.OrganizationName))
                        session.OrganizationName = _orgContext.ExtractOrganizationNameFromToken(session.JwtToken, session.OrganizationObjectId);

                    if (string.IsNullOrWhiteSpace(session.OrganizationName) && !string.IsNullOrWhiteSpace(session.OrganizationObjectId))
                    {
                        session.OrganizationName = await _orgContext.ResolveOrganizationNameAsync(session.JwtToken, session.OrganizationObjectId, ct);
                        if (!string.IsNullOrWhiteSpace(session.OrganizationName)) await PersistAsync();
                    }
                }
                catch
                {
                    // Name resolution is cosmetic; a restored session is still valid without it.
                }
            }
        }

        if (session.IsAuthenticated) OnAuthenticated();
        return Snapshot();
    }

    public object Logout()
    {
        _licence.OnSignedOut();
        _persistence.ClearSession();
        SessionManager.Instance.ClearSession();
        // ClearSession also wipes database and Tally settings; they are machine config, not user state.
        _config.ApplyAllToSession();
        return Snapshot();
    }

    private readonly Licensing.LicenceService _licence;

    private void OnAuthenticated()
    {
        _config.ApplyAllToSession();
        _licence.OnSignedIn();
        _background.EnsureStarted();
    }

    /// <summary>The organisation changed: the licence belongs to the organisation, so check again.</summary>
    public void OnOrganizationChanged() => _licence.OnSignedIn();

    public Task PersistAsync()
    {
        var session = SessionManager.Instance;
        if (!session.IsAuthenticated || string.IsNullOrWhiteSpace(session.JwtToken)) return Task.CompletedTask;

        return _persistence.SaveSessionAsync(new UserSessionData
        {
            Token = session.JwtToken ?? string.Empty,
            UserId = session.UserId != Guid.Empty ? session.UserId.ToString() : session.UserObjectId,
            UserObjectId = session.UserObjectId,
            Username = session.Username ?? string.Empty,
            OrganizationId = session.OrganizationId != Guid.Empty ? session.OrganizationId.ToString() : session.OrganizationObjectId,
            OrganizationObjectId = session.OrganizationObjectId,
            OrganizationName = session.OrganizationName,
            Authority = session.Authority ?? string.Empty,
            IsTrialExpired = session.IsTrialExpired
        });
    }

    public static Guid ToDeterministicGuid(string input)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        var guidBytes = new byte[16];
        Array.Copy(hash, guidBytes, 16);
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50);
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80);
        return new Guid(guidBytes);
    }
}
