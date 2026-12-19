namespace Rechunk.Chaos.Tests;

public class ChaosCliSmokeTests
{
    [Fact]
    public void Help_returns_zero_and_writes_usage()
    {
        var (code, output, error) = Run("--help");

        Assert.Equal(0, code);
        Assert.Contains("Usage:", output, StringComparison.Ordinal);
        Assert.Contains("--help", output, StringComparison.Ordinal);
        Assert.Contains("-h", output, StringComparison.Ordinal);
        Assert.Equal(string.Empty, error);
    }

    [Fact]
    public void Short_help_returns_zero_and_writes_usage()
    {
        var (code, output, error) = Run("-h");

        Assert.Equal(0, code);
        Assert.Contains("Usage:", output, StringComparison.Ordinal);
        Assert.Equal(string.Empty, error);
    }

    [Fact]
    public void Missing_arguments_return_nonzero_and_an_error()
    {
        var (code, output, error) = Run();

        Assert.NotEqual(0, code);
        Assert.Equal(string.Empty, output);
        Assert.Contains("Missing arguments", error, StringComparison.Ordinal);
    }

    [Fact]
    public void Unknown_arguments_return_nonzero_and_an_error()
    {
        var (code, output, error) = Run("--not-a-command");

        Assert.NotEqual(0, code);
        Assert.Equal(string.Empty, output);
        Assert.Contains("Unknown arguments", error, StringComparison.Ordinal);
        Assert.Contains("--not-a-command", error, StringComparison.Ordinal);
    }

    private static (int Code, string Output, string Error) Run(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = Program.Run(args, output, error);
        return (code, output.ToString(), error.ToString());
    }
}
