using System;
using System.Text.Json;
using QubicExplorer.Indexer.Models;

namespace QubicExplorer.Indexer.Services;

/// <summary>
/// Parses the EP≥241 prediction-phase custom-log events the core node emits.
///
/// <para>Core emits these as <c>LOG_CUSTOM_MESSAGES</c> (log type 255) with a short
/// ASCII identifier followed by a packed body — see qubic/core doc/ant_colony_mining.md
/// §2.4a "Event log".  The three events are:</para>
/// <list type="bullet">
///   <item><b>PRED_SWI</b> — the switch tick.  <c>computorsQualified</c>, <c>firstHour</c>.</item>
///   <item><b>PRED_ANS</b> — one per identity per hour-close.  <c>publicKey</c>, <c>hour</c>,
///     <c>solutionTick</c>, <c>solutionIndexInTick</c>, <c>answer</c> (0 down, 1 up, 2 none).</item>
///   <item><b>PRED_RES</b> — one per hour-price-store.  <c>hour</c>, <c>target</c>
///     (0 down, 1 up, 2 no price).</item>
/// </list>
///
/// <para>Shapes are "best-effort" — Bob may emit the body as a JSON object with named
/// fields (preferred) or as a packed binary blob exposed via <c>GetRawBodyJson()</c>.  The
/// parsers below accept both named-field JSON and (if the project later adds binary
/// decoding here) will be extended to handle the raw layout.  A row the parser cannot
/// understand returns null so the caller falls through — no PRED_* row is better than a
/// wrong one.</para>
/// </summary>
public static class PredictionLogParser
{
    public const string PredSwiName = "PRED_SWI";
    public const string PredAnsName = "PRED_ANS";
    public const string PredResName = "PRED_RES";

    /// <summary>Row written to <c>qubic.prediction_switch</c>.</summary>
    public sealed record SwitchRow(
        uint Epoch,
        ulong SwitchTick,
        uint FirstHour,
        uint ComputorsQualified,
        DateTime Timestamp);

    /// <summary>Row written to <c>qubic.prediction_answers</c>.</summary>
    public sealed record AnswerRow(
        uint Epoch,
        uint Hour,
        string PublicKey,
        byte Answer,
        ulong SolutionTick,
        uint SolutionIndexInTick,
        ulong CloseTick,
        DateTime Timestamp);

    /// <summary>Row written to <c>qubic.prediction_results</c>.</summary>
    public sealed record ResultRow(
        uint Epoch,
        uint Hour,
        byte Target,
        ulong StoreTick,
        DateTime Timestamp);

    /// <summary>Parse a Bob log row into one of the three prediction event records.
    /// Returns null when the log isn't a CustomMessage or doesn't match any known
    /// PRED_* name, or when the body can't be decoded.  The caller passes a timestamp
    /// explicitly (usually the enclosing tick's timestamp) because the log itself
    /// doesn't always carry one.</summary>
    public static object? TryParse(BobLog log, ulong tick, DateTime timestamp)
    {
        if (log.LogType != QubicExplorer.Indexer.Models.BobLogTypes.CustomMessage) return null;
        if (!log.Body.HasValue || log.Body.Value.ValueKind != JsonValueKind.Object) return null;

        // Bob's custom-message JSON carries a short string identifier (one of
        // PRED_SWI/PRED_ANS/PRED_RES per the core doc).  We accept the common
        // field names "name", "event" and "kind" so changes to the Bob shape
        // don't require changing this parser.
        var body = log.Body.Value;
        if (!TryGetString(body, "name", out var name)
            && !TryGetString(body, "event", out name)
            && !TryGetString(body, "kind", out name))
        {
            return null;
        }

        return name switch
        {
            PredSwiName => ParseSwitch(body, log.Epoch, tick, timestamp),
            PredAnsName => ParseAnswer(body, log.Epoch, tick, timestamp),
            PredResName => ParseResult(body, log.Epoch, tick, timestamp),
            _ => null,
        };
    }

    private static SwitchRow? ParseSwitch(JsonElement body, uint epoch, ulong tick, DateTime ts)
    {
        if (!TryGetUInt32(body, "firstHour", out var firstHour)) return null;
        if (!TryGetUInt32(body, "computorsQualified", out var qualified)) return null;
        return new SwitchRow(epoch, tick, firstHour, qualified, ts);
    }

    private static AnswerRow? ParseAnswer(JsonElement body, uint epoch, ulong tick, DateTime ts)
    {
        if (!TryGetString(body, "publicKey", out var pk) || string.IsNullOrEmpty(pk)) return null;
        if (!TryGetUInt32(body, "hour", out var hour)) return null;
        if (!TryGetByte(body, "answer", out var answer)) return null;
        // solutionTick + solutionIndexInTick identify WHICH accepted solution of the
        // identity owned the answer when the hour closed.  Both nullable in older Bob
        // builds — default 0 so the row still lands and the UI can distinguish via
        // "none" answers later.
        TryGetUInt64(body, "solutionTick", out var solutionTick);
        TryGetUInt32(body, "solutionIndexInTick", out var solutionIdx);
        return new AnswerRow(epoch, hour, pk, answer, solutionTick, solutionIdx, tick, ts);
    }

    private static ResultRow? ParseResult(JsonElement body, uint epoch, ulong tick, DateTime ts)
    {
        if (!TryGetUInt32(body, "hour", out var hour)) return null;
        if (!TryGetByte(body, "target", out var target)) return null;
        return new ResultRow(epoch, hour, target, tick, ts);
    }

    // ── primitives — tolerant of string-encoded numbers (Bob sometimes stringifies u64s) ──

    private static bool TryGetString(JsonElement o, string prop, out string value)
    {
        if (o.TryGetProperty(prop, out var p) && p.ValueKind == JsonValueKind.String)
        {
            value = p.GetString() ?? string.Empty;
            return true;
        }
        value = string.Empty;
        return false;
    }

    private static bool TryGetUInt32(JsonElement o, string prop, out uint value)
    {
        if (o.TryGetProperty(prop, out var p))
        {
            if (p.ValueKind == JsonValueKind.Number && p.TryGetUInt32(out value)) return true;
            if (p.ValueKind == JsonValueKind.String && uint.TryParse(p.GetString(), out value)) return true;
        }
        value = 0;
        return false;
    }

    private static bool TryGetUInt64(JsonElement o, string prop, out ulong value)
    {
        if (o.TryGetProperty(prop, out var p))
        {
            if (p.ValueKind == JsonValueKind.Number && p.TryGetUInt64(out value)) return true;
            if (p.ValueKind == JsonValueKind.String && ulong.TryParse(p.GetString(), out value)) return true;
        }
        value = 0;
        return false;
    }

    private static bool TryGetByte(JsonElement o, string prop, out byte value)
    {
        if (o.TryGetProperty(prop, out var p))
        {
            if (p.ValueKind == JsonValueKind.Number && p.TryGetByte(out value)) return true;
            if (p.ValueKind == JsonValueKind.String && byte.TryParse(p.GetString(), out value)) return true;
        }
        value = 0;
        return false;
    }
}
