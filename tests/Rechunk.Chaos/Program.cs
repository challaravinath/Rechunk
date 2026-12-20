namespace Rechunk.Chaos;

public static class Program
{
    public static int Main(string[] args) => Run(args, Console.Out, Console.Error);

    public static int Run(string[] args, TextWriter output, TextWriter error)
    {
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

        if (args.Length == 0)
        {
            error.WriteLine("Missing arguments. Pass --help for usage.");
            return 1;
        }

        if (args.Length == 1 && args[0] is "--help" or "-h")
        {
            WriteUsage(output);
            return 0;
        }

        if (args.Length == 2 && args[0] == "--echo")
        {
            output.WriteLine(args[1]);
            return 0;
        }

        if (args.Length == 2 && args[0] == "--sleep-ms")
        {
            if (!int.TryParse(args[1], out var milliseconds) || milliseconds < 0)
            {
                error.WriteLine("sleep-ms needs a non-negative integer.");
                return 1;
            }

            output.WriteLine("ready");
            output.Flush();
            Thread.Sleep(milliseconds);
            output.WriteLine("done");
            return 0;
        }

        error.WriteLine($"Unknown arguments: {string.Join(' ', args)}");
        return 1;
    }

    private static void WriteUsage(TextWriter output)
    {
        output.WriteLine("Rechunk chaos runner");
        output.WriteLine();
        output.WriteLine("Usage: Rechunk.Chaos --help");
        output.WriteLine();
        output.WriteLine("  --help, -h    Show this usage.");
    }
}
