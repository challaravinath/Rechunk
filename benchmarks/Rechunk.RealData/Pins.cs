using System.Text;

namespace Rechunk.RealData;

/// <summary>
/// Pinned inputs for the public data runs. The files themselves stay in the temp folder.
/// </summary>
public static class Pins
{
    public const string DocsRepo = "https://github.com/dotnet/docs.git";

    public const string DocsOldCommit = "82937f4b2a89a5a160719ada30fe4cdab947907a";

    public const string DocsOldDate = "2026-11-06";

    public const string DocsLicense = "CC-BY-4.0";

    public const string DocsLicenseName = "Creative Commons Attribution 4.0 International";

    public const string DocsLicenseUrl = "https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE";

    public const string DocsNewCommit = "febe6ad2a1714b142254e70ba47ef145a7160524";

    public const string DocsNewDate = "2026-11-30";

    public const int DocsSampleFiles = 400;

    public const uint DocsSampleSeed = 2026;

    public const string SyntheaUrl = "https://synthetichealth.github.io/synthea-sample-data/downloads/10k_synthea_covid19_csv.zip";

    public const string SyntheaPage = "https://synthetichealth.github.io/downloads.html";

    public const string SyntheaTerms = "https://synthea.mitre.org/terms";

    public const string SyntheaSha256 = "559757dc849f4361a328f456d2c0a20c6df72419068321c753c6be787161e937";

    public const int HealthcarePatients = 400;

    public const string GretelUrl = "https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual/resolve/main/data/English_train-00000-of-00001.parquet";

    public const string GretelPage = "https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual";

    public const string GretelSha256 = "2858af81ec59d8528f81059facb099ac33e6b47caf2501da3eac113bccfee9c7";

    public const string InsuranceUrl = "https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2/resolve/main/data.parquet";

    public const string InsurancePage = "https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2";

    public const string InsuranceSha256 = "d9f14419b47923656c8a5d10e37e49977bd28d4b903f638c8ea7f2e732db7cfb";

    // 32 bytes, fixed so a later run opens the same wrapped key file. It is not a production secret.
    public static ReadOnlyMemory<byte> WrappingKey { get; } = Encoding.ASCII.GetBytes("rechunk-benchmark-key-32-bytes!!");

    public static string CacheRoot => Path.Combine(Path.GetTempPath(), "rechunk-realdata");
}
