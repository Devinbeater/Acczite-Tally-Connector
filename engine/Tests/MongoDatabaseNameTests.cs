using Acczite20.Services;
using Xunit;

namespace Acczite.Engine.Tests;

/// <summary>
/// The MongoDB database comes from the connection URI. A separate name used to be accepted and
/// silently ignored, which sent data to acczite_master instead of the database asked for.
/// </summary>
public class MongoDatabaseNameTests
{
    [Theory]
    [InlineData("mongodb://127.0.0.1:27017/acczite_a", "acczite_a")]
    [InlineData("mongodb://user:p%40ss@host:27017/acczite_prod?authSource=admin", "acczite_prod")]
    [InlineData("mongodb+srv://user:pass@cluster0.example.net/books?retryWrites=true", "books")]
    [InlineData("  mongodb://host/trimmed  ", "trimmed")]
    public void Database_comes_from_the_uri_path(string uri, string expected)
    {
        Assert.Equal(expected, MongoDatabaseName.FromUri(uri));
        Assert.Equal(expected, MongoDatabaseName.Resolve(uri));
    }

    [Theory]
    [InlineData("mongodb://127.0.0.1:27017")]
    [InlineData("mongodb://127.0.0.1:27017/")]
    [InlineData("mongodb://host:27017/?authSource=admin")]
    [InlineData("not a uri")]
    [InlineData("")]
    [InlineData(null)]
    public void Without_a_database_in_the_uri_the_default_is_used(string? uri)
    {
        Assert.Null(MongoDatabaseName.FromUri(uri));
        Assert.Equal("acczite_master", MongoDatabaseName.Resolve(uri));
    }

    [Theory]
    [InlineData("mongodb://h/acczite_a", null)]
    [InlineData("mongodb://h/acczite_a", "")]
    [InlineData("mongodb://h/acczite_a", "   ")]
    [InlineData("mongodb://h/acczite_a", "acczite_a")]
    [InlineData("mongodb://h", null)]
    public void No_conflict_when_the_name_is_absent_or_matches(string uri, string? separate) =>
        Assert.Null(MongoDatabaseName.ConflictWithSeparateName(uri, separate));

    [Fact]
    public void A_separate_name_without_one_in_the_uri_is_refused_with_how_to_fix_it()
    {
        // The case that misrouted a test sync: URI without a path plus database "acczite_tallytest".
        var error = MongoDatabaseName.ConflictWithSeparateName("mongodb://127.0.0.1:27017", "acczite_tallytest");
        Assert.NotNull(error);
        Assert.Contains("mongodb://host:27017/acczite_tallytest", error);
        Assert.Contains("acczite_master", error);
    }

    [Fact]
    public void Identity_names_server_and_database_without_credentials()
    {
        var id = MongoDatabaseName.Identity("mongodb://user:secret@Host.Example:27018/acczite_a?authSource=admin");
        Assert.Equal("mongodb://host.example:27018/acczite_a", id);
        Assert.DoesNotContain("secret", id);
        Assert.DoesNotContain("user", id);
    }

    [Fact]
    public void Identity_is_the_same_for_the_same_database_and_differs_otherwise()
    {
        var a = MongoDatabaseName.Identity("mongodb://u:p@127.0.0.1:27017/acczite_a?retryWrites=true");
        Assert.Equal(a, MongoDatabaseName.Identity("mongodb://127.0.0.1:27017/acczite_a"));
        Assert.NotEqual(a, MongoDatabaseName.Identity("mongodb://127.0.0.1:27017/acczite_b"));      // other database
        Assert.NotEqual(a, MongoDatabaseName.Identity("mongodb://10.0.0.5:27017/acczite_a"));       // other server
        Assert.Equal(MongoDatabaseName.Identity("mongodb://b:27017,a:27017/x"),
                     MongoDatabaseName.Identity("mongodb://a:27017,b:27017/x"));                    // replica set order
        Assert.Equal("mongodb://127.0.0.1:27017/acczite_master", MongoDatabaseName.Identity("mongodb://127.0.0.1:27017"));
    }

    [Theory]
    [InlineData("mongodb://h/acczite_a", "acczite_b")]
    [InlineData("mongodb://h/Acczite_A", "acczite_a")] // MongoDB treats these as different databases
    public void A_separate_name_that_differs_from_the_uri_is_refused(string uri, string separate)
    {
        var error = MongoDatabaseName.ConflictWithSeparateName(uri, separate);
        Assert.NotNull(error);
        Assert.Contains(separate, error);
    }
}
