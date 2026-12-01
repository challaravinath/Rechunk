using System.Diagnostics;
using System.Globalization;
using System.Text;

namespace Rechunk.RealData;

public static class HealthcareBench
{
    public static async Task RunAsync()
    {
        Console.WriteLine("## healthcare");
        BenchStore.PrintMachine();
        var zip = await DataCache.GetAsync("synthea-10k-covid19.zip", Pins.SyntheaUrl, Pins.SyntheaSha256);
        var records = Load(zip);
        Console.WriteLine("patients in the zip, used: " + records.Count.ToString(CultureInfo.InvariantCulture) + " of the first " + Pins.HealthcarePatients.ToString(CultureInfo.InvariantCulture) + " by id");
        var chunks = records.Sum(r => r.Chunks.Count);
        var encounters = records.Sum(r => r.Encounters);
        var conditions = records.Sum(r => r.Conditions);
        Console.WriteLine("chunks: " + chunks.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("encounter rows: " + encounters.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("condition rows: " + conditions.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("demographic chunks with a name: " + records.Count(r => r.HasName).ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("demographic chunks with a street: " + records.Count(r => r.HasStreet).ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("demographic chunks with an SSN field: " + records.Count(r => r.HasSsn).ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("This zip has no claims.csv. Claim cost, payer coverage, and the base cost are columns on the encounter.");
        Console.WriteLine();

        var flat = new List<CorpusChunk>();
        foreach (var record in records)
        {
            foreach (var chunk in record.Chunks)
            {
                flat.Add(new CorpusChunk(record.PatientId, chunk.Text));
            }
        }

        var detector = new BuiltInPiiDetector();
        var rawFindings = CountFindings(detector, flat.Select(c => c.Text));
        PrintFindings("raw chunks", rawFindings);

        var memory = await Program.MeasureAsync(flat, 3, 0.85, null, countExactText: false);
        Console.WriteLine(
            "in memory dedup, scan off: exact " + memory.Stats.Exact.ToString(CultureInfo.InvariantCulture)
            + " simhash " + memory.Stats.SimHash.ToString(CultureInfo.InvariantCulture)
            + " minhash " + memory.Stats.MinHash.ToString(CultureInfo.InvariantCulture)
            + " saved " + memory.Stats.Saved.ToString(CultureInfo.InvariantCulture)
            + " left " + memory.Stats.Unique.ToString(CultureInfo.InvariantCulture)
            + " ms " + memory.Stats.Milliseconds.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine();

        await IngestPass("before, scan off", records, policy: null, erase: false);
        await IngestPass("after, mask", records, PiiPolicy.Mask, erase: true);
        await IngestPass("after, block", records, PiiPolicy.Block, erase: false);
    }

    private static async Task IngestPass(string label, IReadOnlyList<PatientRecord> records, PiiPolicy? policy, bool erase)
    {
        await using var store = BenchStore.OpenSqlite("healthcare-" + (policy?.ToString() ?? "off"), keyed: true);
        await store.EnsureKeyAsync("healthcare");
        var pipeline = store.Pipeline(options =>
        {
            if (policy is { } set)
            {
                BuiltInTypes.Apply(options, set);
            }
        });
        var tracker = store.Tracker(pipeline);
        var embedder = new CountingEmbedder { Texts = new List<string>() };
        var sink = new RecordingSink();
        var kept = 0;
        var skipped = 0;
        var embedded = 0;
        var blocked = 0;
        var watch = Stopwatch.StartNew();
        foreach (var record in records)
        {
            var result = await tracker.ReviseAsync(
                new DocumentId(record.PatientId),
                "healthcare",
                record.Chunks,
                embedder,
                sink,
                source: "synthea");
            if (result.Status is not (RevisionStatus.Applied or RevisionStatus.Unchanged))
            {
                throw new InvalidOperationException(label + " revision " + result.Status);
            }

            kept += result.Kept;
            skipped += result.Skipped;
            embedded += result.Embedded;
            blocked += result.PiiBlocked;
        }

        watch.Stop();
        var sentFindings = CountFindings(new BuiltInPiiDetector(), embedder.Texts!);
        Console.WriteLine(
            label + ": chunks " + records.Sum(r => r.Chunks.Count).ToString(CultureInfo.InvariantCulture)
            + " sent " + embedder.Chunks.ToString(CultureInfo.InvariantCulture)
            + " embedded " + embedded.ToString(CultureInfo.InvariantCulture)
            + " dedup skipped " + skipped.ToString(CultureInfo.InvariantCulture)
            + " kept " + kept.ToString(CultureInfo.InvariantCulture)
            + " blocked " + blocked.ToString(CultureInfo.InvariantCulture)
            + " ms " + watch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine(
            label + " unmasked PII chunks sent to the embedder: "
            + sentFindings.Chunks.ToString(CultureInfo.InvariantCulture));
        PrintFindings(label + " findings in texts sent to the embedder", sentFindings);

        if (!erase)
        {
            Console.WriteLine();
            return;
        }

        var access = new List<double>(records.Count);
        foreach (var record in records)
        {
            var one = Stopwatch.StartNew();
            var report = await pipeline.AccessReportAsync("healthcare", new SubjectRef("patient", record.PatientId));
            one.Stop();
            access.Add(one.Elapsed.TotalMilliseconds);
            if (!report.Available)
            {
                throw new InvalidOperationException("Access report was not available for " + record.PatientId);
            }
        }

        var accessSummary = BenchStore.Summarize(access);
        Console.WriteLine(
            "access reports: " + accessSummary.Count.ToString(CultureInfo.InvariantCulture)
            + " total ms " + BenchStore.Ms(accessSummary.TotalMs)
            + " min " + BenchStore.Ms(accessSummary.MinMs)
            + " median " + BenchStore.Ms(accessSummary.MedianMs)
            + " max " + BenchStore.Ms(accessSummary.MaxMs));

        var eraseMs = new List<double>(records.Count);
        var verified = 0;
        var removed = 0;
        var leftover = 0;
        string? sampleSignature = null;
        ErasureReceipt? sample = null;
        foreach (var record in records)
        {
            var one = Stopwatch.StartNew();
            var receipt = await pipeline.EraseSubjectAsync("healthcare", new SubjectRef("patient", record.PatientId));
            one.Stop();
            eraseMs.Add(one.Elapsed.TotalMilliseconds);
            if (!receipt.Available || receipt.Signature is null)
            {
                throw new InvalidOperationException("Erase did not return a signed receipt for " + record.PatientId);
            }

            if (!await pipeline.VerifyErasureReceiptAsync("healthcare", receipt))
            {
                throw new InvalidOperationException("Receipt did not verify for " + record.PatientId);
            }

            verified++;
            removed += receipt.ChunksRemoved;
            sample ??= receipt;
            var after = await pipeline.AccessReportAsync("healthcare", new SubjectRef("patient", record.PatientId));
            leftover += after.ChunkCount;
        }

        var eraseSummary = BenchStore.Summarize(eraseMs);
        Console.WriteLine(
            "erase: subjects " + eraseSummary.Count.ToString(CultureInfo.InvariantCulture)
            + " chunks removed " + removed.ToString(CultureInfo.InvariantCulture)
            + " receipts verified " + verified.ToString(CultureInfo.InvariantCulture)
            + " leftover chunks " + leftover.ToString(CultureInfo.InvariantCulture)
            + " total ms " + BenchStore.Ms(eraseSummary.TotalMs)
            + " min " + BenchStore.Ms(eraseSummary.MinMs)
            + " median " + BenchStore.Ms(eraseSummary.MedianMs)
            + " max " + BenchStore.Ms(eraseSummary.MaxMs));
        if (sample is not null)
        {
            sampleSignature = sample.Signature;
            var tampered = sample with { Signature = new string('0', sampleSignature!.Length) };
            var stillValid = await pipeline.VerifyErasureReceiptAsync("healthcare", tampered);
            Console.WriteLine("tampered receipt verifies: " + stillValid.ToString());
            if (stillValid)
            {
                throw new InvalidOperationException("A tampered receipt verified.");
            }
        }

        if (leftover != 0)
        {
            throw new InvalidOperationException("Erased subjects still had " + leftover.ToString(CultureInfo.InvariantCulture) + " chunks.");
        }

        Console.WriteLine();
    }

    private static FindingCount CountFindings(BuiltInPiiDetector detector, IEnumerable<string> texts)
    {
        var byType = new Dictionary<string, int>(StringComparer.Ordinal);
        var chunks = 0;
        var findings = 0;
        foreach (var text in texts)
        {
            var found = detector.Scan(text);
            if (found.Count == 0)
            {
                continue;
            }

            chunks++;
            findings += found.Count;
            foreach (var hit in found)
            {
                byType.TryGetValue(hit.Type.Name, out var n);
                byType[hit.Type.Name] = n + 1;
            }
        }

        return new FindingCount(chunks, findings, byType);
    }

    private static void PrintFindings(string label, FindingCount count)
    {
        Console.WriteLine(label + ": chunks with a finding " + count.Chunks.ToString(CultureInfo.InvariantCulture) + " findings " + count.Findings.ToString(CultureInfo.InvariantCulture));
        foreach (var pair in count.ByType.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            Console.WriteLine("  " + pair.Key + " " + pair.Value.ToString(CultureInfo.InvariantCulture));
        }
    }

    private static List<PatientRecord> Load(string zipPath)
    {
        var patients = new List<PatientRow>();
        using (var stream = DataCache.OpenZipEntry(zipPath, "patients.csv"))
        using (var reader = new StreamReader(stream))
        {
            Dictionary<string, int>? header = null;
            foreach (var row in CsvRows.Read(reader))
            {
                if (header is null)
                {
                    header = CsvRows.Header(row);
                    continue;
                }

                patients.Add(new PatientRow(
                    CsvRows.Cell(row, header, "Id"),
                    CsvRows.Cell(row, header, "BIRTHDATE"),
                    CsvRows.Cell(row, header, "PREFIX"),
                    CsvRows.Cell(row, header, "FIRST"),
                    CsvRows.Cell(row, header, "LAST"),
                    CsvRows.Cell(row, header, "SUFFIX"),
                    CsvRows.Cell(row, header, "GENDER"),
                    CsvRows.Cell(row, header, "RACE"),
                    CsvRows.Cell(row, header, "ETHNICITY"),
                    CsvRows.Cell(row, header, "ADDRESS"),
                    CsvRows.Cell(row, header, "CITY"),
                    CsvRows.Cell(row, header, "STATE"),
                    CsvRows.Cell(row, header, "ZIP"),
                    CsvRows.Cell(row, header, "SSN"),
                    CsvRows.Cell(row, header, "DRIVERS"),
                    CsvRows.Cell(row, header, "PASSPORT")));
            }

            if (header is null)
            {
                throw new InvalidDataException("patients.csv was empty.");
            }
        }

        patients.Sort((a, b) => string.CompareOrdinal(a.Id, b.Id));
        if (patients.Count > Pins.HealthcarePatients)
        {
            patients.RemoveRange(Pins.HealthcarePatients, patients.Count - Pins.HealthcarePatients);
        }

        var wanted = patients.Select(p => p.Id).ToHashSet(StringComparer.Ordinal);
        var encounters = new Dictionary<string, List<EncounterRow>>(StringComparer.Ordinal);
        var conditions = new Dictionary<string, List<ConditionRow>>(StringComparer.Ordinal);
        ReadEncounters(zipPath, wanted, encounters);
        ReadConditions(zipPath, wanted, conditions);

        var records = new List<PatientRecord>(patients.Count);
        foreach (var patient in patients)
        {
            encounters.TryGetValue(patient.Id, out var visits);
            visits ??= new List<EncounterRow>();
            visits.Sort((a, b) =>
            {
                var byStart = string.CompareOrdinal(a.Start, b.Start);
                return byStart != 0 ? byStart : string.CompareOrdinal(a.Id, b.Id);
            });
            conditions.TryGetValue(patient.Id, out var problems);
            problems ??= new List<ConditionRow>();
            var byEncounter = new Dictionary<string, List<ConditionRow>>(StringComparer.Ordinal);
            foreach (var problem in problems)
            {
                if (!byEncounter.TryGetValue(problem.Encounter, out var list))
                {
                    list = new List<ConditionRow>();
                    byEncounter[problem.Encounter] = list;
                }

                list.Add(problem);
            }

            var subject = new SubjectRef("patient", patient.Id);
            var chunks = new List<ChunkInput>();
            var demo = Demographics(patient);
            chunks.Add(new ChunkInput(0, demo) { Subjects = new[] { subject } });
            var ordinal = 1;
            foreach (var visit in visits)
            {
                byEncounter.TryGetValue(visit.Id, out var linked);
                chunks.Add(new ChunkInput(ordinal++, EncounterText(patient.Id, visit, linked)) { Subjects = new[] { subject } });
                chunks.Add(new ChunkInput(ordinal++, ClaimText(patient.Id, visit)) { Subjects = new[] { subject } });
            }

            records.Add(new PatientRecord(
                patient.Id,
                chunks,
                visits.Count,
                problems.Count,
                !string.IsNullOrWhiteSpace(patient.First) || !string.IsNullOrWhiteSpace(patient.Last),
                !string.IsNullOrWhiteSpace(patient.Address),
                !string.IsNullOrWhiteSpace(patient.Ssn)));
        }

        return records;
    }

    private static void ReadEncounters(string zipPath, HashSet<string> wanted, Dictionary<string, List<EncounterRow>> into)
    {
        using var stream = DataCache.OpenZipEntry(zipPath, "encounters.csv");
        using var reader = new StreamReader(stream);
        Dictionary<string, int>? header = null;
        foreach (var row in CsvRows.Read(reader))
        {
            if (header is null)
            {
                header = CsvRows.Header(row);
                continue;
            }

            var patient = CsvRows.Cell(row, header, "PATIENT");
            if (!wanted.Contains(patient))
            {
                continue;
            }

            if (!into.TryGetValue(patient, out var list))
            {
                list = new List<EncounterRow>();
                into[patient] = list;
            }

            list.Add(new EncounterRow(
                CsvRows.Cell(row, header, "Id"),
                CsvRows.Cell(row, header, "START"),
                CsvRows.Cell(row, header, "STOP"),
                CsvRows.Cell(row, header, "ENCOUNTERCLASS"),
                CsvRows.Cell(row, header, "DESCRIPTION"),
                CsvRows.Cell(row, header, "REASONDESCRIPTION"),
                CsvRows.Cell(row, header, "BASE_ENCOUNTER_COST"),
                CsvRows.Cell(row, header, "TOTAL_CLAIM_COST"),
                CsvRows.Cell(row, header, "PAYER_COVERAGE")));
        }

        if (header is null)
        {
            throw new InvalidDataException("encounters.csv was empty.");
        }
    }

    private static void ReadConditions(string zipPath, HashSet<string> wanted, Dictionary<string, List<ConditionRow>> into)
    {
        using var stream = DataCache.OpenZipEntry(zipPath, "conditions.csv");
        using var reader = new StreamReader(stream);
        Dictionary<string, int>? header = null;
        foreach (var row in CsvRows.Read(reader))
        {
            if (header is null)
            {
                header = CsvRows.Header(row);
                continue;
            }

            var patient = CsvRows.Cell(row, header, "PATIENT");
            if (!wanted.Contains(patient))
            {
                continue;
            }

            if (!into.TryGetValue(patient, out var list))
            {
                list = new List<ConditionRow>();
                into[patient] = list;
            }

            list.Add(new ConditionRow(
                CsvRows.Cell(row, header, "ENCOUNTER"),
                CsvRows.Cell(row, header, "CODE"),
                CsvRows.Cell(row, header, "DESCRIPTION"),
                CsvRows.Cell(row, header, "START"),
                CsvRows.Cell(row, header, "STOP")));
        }

        if (header is null)
        {
            throw new InvalidDataException("conditions.csv was empty.");
        }
    }

    private static string Demographics(PatientRow patient)
    {
        var text = new StringBuilder();
        text.Append("Patient ").Append(patient.Id).Append('\n');
        text.Append("Name: ").Append(JoinName(patient)).Append('\n');
        Line(text, "Birth date", patient.Birth);
        Line(text, "Sex", patient.Gender);
        Line(text, "Race", patient.Race);
        Line(text, "Ethnicity", patient.Ethnicity);
        var street = string.Join(", ", new[] { patient.Address, patient.City, patient.State }.Where(s => !string.IsNullOrWhiteSpace(s)));
        if (!string.IsNullOrWhiteSpace(patient.Zip))
        {
            street = string.IsNullOrWhiteSpace(street) ? patient.Zip : street + " " + patient.Zip;
        }

        Line(text, "Address", street);
        Line(text, "SSN", patient.Ssn);
        Line(text, "Drivers license", patient.Drivers);
        Line(text, "Passport", patient.Passport);
        return text.ToString().TrimEnd();
    }

    private static string EncounterText(string patientId, EncounterRow visit, List<ConditionRow>? linked)
    {
        var text = new StringBuilder();
        text.Append("Encounter ").Append(visit.Id).Append('\n');
        text.Append("Patient: ").Append(patientId).Append('\n');
        Line(text, "Start", visit.Start);
        Line(text, "Stop", visit.Stop);
        Line(text, "Class", visit.Class);
        Line(text, "Description", visit.Description);
        Line(text, "Reason", visit.Reason);
        if (linked is not null)
        {
            foreach (var problem in linked.OrderBy(p => p.Code, StringComparer.Ordinal))
            {
                text.Append("Condition: ").Append(problem.Description);
                if (!string.IsNullOrWhiteSpace(problem.Code))
                {
                    text.Append(" (").Append(problem.Code).Append(')');
                }

                if (!string.IsNullOrWhiteSpace(problem.Start))
                {
                    text.Append(" from ").Append(problem.Start);
                }

                if (!string.IsNullOrWhiteSpace(problem.Stop))
                {
                    text.Append(" to ").Append(problem.Stop);
                }

                text.Append('\n');
            }
        }

        return text.ToString().TrimEnd();
    }

    private static string ClaimText(string patientId, EncounterRow visit)
    {
        var text = new StringBuilder();
        text.Append("Claim for encounter ").Append(visit.Id).Append('\n');
        text.Append("Patient: ").Append(patientId).Append('\n');
        Line(text, "Base cost", visit.BaseCost);
        Line(text, "Total claim cost", visit.TotalClaim);
        Line(text, "Payer coverage", visit.Coverage);
        return text.ToString().TrimEnd();
    }

    private static void Line(StringBuilder text, string label, string value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return;
        }

        text.Append(label).Append(": ").Append(value.Trim()).Append('\n');
    }

    private static string JoinName(PatientRow patient)
    {
        return string.Join(' ', new[] { patient.Prefix, patient.First, patient.Last, patient.Suffix }.Where(s => !string.IsNullOrWhiteSpace(s)));
    }

    private sealed record FindingCount(int Chunks, int Findings, Dictionary<string, int> ByType);

    private sealed record PatientRecord(
        string PatientId,
        List<ChunkInput> Chunks,
        int Encounters,
        int Conditions,
        bool HasName,
        bool HasStreet,
        bool HasSsn);

    private sealed record PatientRow(
        string Id,
        string Birth,
        string Prefix,
        string First,
        string Last,
        string Suffix,
        string Gender,
        string Race,
        string Ethnicity,
        string Address,
        string City,
        string State,
        string Zip,
        string Ssn,
        string Drivers,
        string Passport);

    private sealed record EncounterRow(
        string Id,
        string Start,
        string Stop,
        string Class,
        string Description,
        string Reason,
        string BaseCost,
        string TotalClaim,
        string Coverage);

    private sealed record ConditionRow(string Encounter, string Code, string Description, string Start, string Stop);
}
