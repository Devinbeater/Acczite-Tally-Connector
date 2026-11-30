namespace Acczite.Engine.Endpoints;

/// <summary>
/// One group of routes. Every implementation in this assembly is discovered and mapped at
/// start-up, so a new screen can add its own file here without touching Program.cs.
/// </summary>
public interface IEndpointModule
{
    void Map(IEndpointRouteBuilder app);
}
