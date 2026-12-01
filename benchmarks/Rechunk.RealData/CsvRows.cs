using System.Text;

namespace Rechunk.RealData;

/// <summary>
/// Reads RFC 4180 style CSV from a text reader. Quoted commas and line breaks stay inside the field.
/// </summary>
public static class CsvRows
{
    public static IEnumerable<string[]> Read(TextReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        var row = new List<string>();
        var field = new StringBuilder();
        var quoted = false;

        while (true)
        {
            var next = reader.Read();
            if (next < 0)
            {
                if (quoted)
                {
                    throw new InvalidDataException("A quoted CSV field was not closed.");
                }

                if (field.Length > 0 || row.Count > 0)
                {
                    row.Add(field.ToString());
                    yield return row.ToArray();
                }

                yield break;
            }

            var c = (char)next;
            if (quoted)
            {
                if (c == '"')
                {
                    if (reader.Peek() == '"')
                    {
                        reader.Read();
                        field.Append('"');
                    }
                    else
                    {
                        quoted = false;
                    }
                }
                else
                {
                    field.Append(c);
                }

                continue;
            }

            if (c == '"')
            {
                quoted = true;
            }
            else if (c == ',')
            {
                row.Add(field.ToString());
                field.Clear();
            }
            else if (c == '\n')
            {
                row.Add(field.ToString());
                field.Clear();
                yield return row.ToArray();
                row.Clear();
            }
            else if (c != '\r')
            {
                field.Append(c);
            }
        }
    }

    public static Dictionary<string, int> Header(string[] cells)
    {
        var map = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < cells.Length; i++)
        {
            var name = cells[i].Trim().TrimStart('\uFEFF');
            map[name] = i;
        }

        return map;
    }

    public static string Cell(string[] row, Dictionary<string, int> header, string name)
    {
        if (!header.TryGetValue(name, out var index) || index >= row.Length)
        {
            return string.Empty;
        }

        return row[index];
    }
}
