namespace Rechunk.RealData;

public static class PublicBench
{
    public static async Task<int> RunAsync(string[] args)
    {
        var which = args[0];
        try
        {
            switch (which)
            {
                case "--docs":
                    await DocsBench.RunAsync();
                    break;
                case "--healthcare":
                    await HealthcareBench.RunAsync();
                    break;
                case "--finance":
                    await FinanceBench.RunAsync();
                    break;
                case "--insurance":
                    await InsuranceBench.RunAsync();
                    break;
                case "--public":
                    await DocsBench.RunAsync();
                    await HealthcareBench.RunAsync();
                    await FinanceBench.RunAsync();
                    await InsuranceBench.RunAsync();
                    break;
                default:
                    Console.Error.WriteLine("Unknown public data command.");
                    return 1;
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(ex.GetType().Name + ": " + ex.Message);
            Console.Error.WriteLine(ex.StackTrace);
            return 1;
        }

        return 0;
    }
}
