import type { KsqlExecuteResult, KsqlSource } from "./api";

// ksqlDB fixture for the visual mock host: one server, a stream and a table.
const streams: KsqlSource[] = [{ name: "ORDERS_STREAM", topic: "orders", keyFormat: "KAFKA", valueFormat: "JSON" }];
const tables: KsqlSource[] = [{ name: "ORDER_TOTALS", topic: "ORDER_TOTALS", keyFormat: "KAFKA", valueFormat: "JSON", isWindowed: true }];

export const KSQL_READ_KEYWORDS = new Set(["SELECT", "PRINT", "SHOW", "LIST", "DESCRIBE", "EXPLAIN", "ASSERT"]);

/** First keyword and DROP / TERMINATE target, like the backend classifier. */
export function ksqlKeyword(ksql: string): { keyword: string; target: string } {
  const words = ksql.replace(/--[^\n]*/g, " ").trim().split(/[\s;(]+/).filter(Boolean);
  const keyword = (words[0] ?? "").toUpperCase();
  let rest = words.slice(1);
  if (keyword === "DROP") {
    if (rest[0]?.toUpperCase() === "SOURCE") rest = rest.slice(1);
    rest = rest.slice(1);
    if (rest[0]?.toUpperCase() === "IF" && rest[1]?.toUpperCase() === "EXISTS") rest = rest.slice(2);
  }
  // `TERMINATE QUERY <id>`: QUERY is only a modifier; the object to confirm is the id (backend classifier parity).
  if (keyword === "TERMINATE" && rest.length > 1 && rest[0]?.toUpperCase() === "QUERY") rest = rest.slice(1);
  return { keyword, target: keyword === "DROP" || keyword === "TERMINATE" ? (rest[0] ?? "").replace(/`/g, "") : "" };
}

export function mockKsql(method: string, input: Record<string, unknown>): unknown {
  switch (method) {
    case "kafka/ksql/servers/list": return { servers: [{ name: "local", url: "http://localhost:8088", auth: "none" }] };
    case "kafka/ksql/info": return { version: "0.29.0", kafkaClusterId: "fixture", ksqlServiceId: "default_", serverStatus: "RUNNING" };
    case "kafka/ksql/streams/list": return { streams: structuredClone(streams) };
    case "kafka/ksql/tables/list": return { tables: structuredClone(tables) };
    case "kafka/ksql/execute": {
      const { keyword } = ksqlKeyword(String(input.ksql ?? ""));
      const base = { statement: keyword, truncated: false, durationMs: 12 };
      if (keyword === "SELECT") {
        const rows = Math.min(Number(input.maxRows ?? 100), 3);
        return { ...base, kind: "query", truncated: /EMIT\s+CHANGES/i.test(String(input.ksql)), tables: [{ header: "Row", columnNames: ["`ID` STRING KEY", "`AMOUNT` DOUBLE"], values: Array.from({ length: rows }, (_, i) => [`o-${i}`, 10.5 * (i + 1)]) }] } satisfies KsqlExecuteResult;
      }
      if (keyword === "SHOW" || keyword === "LIST") {
        return { ...base, kind: "statement", tables: [{ header: "Streams", columnNames: ["name", "topic", "keyFormat", "valueFormat"], values: streams.map(row => [row.name, row.topic, row.keyFormat, row.valueFormat]) }] } satisfies KsqlExecuteResult;
      }
      if (!keyword || keyword === "BAD") {
        return { ...base, kind: "statement", tables: [{ header: "Execution error", columnNames: ["message"], values: [["line 1:1: Syntax Error (fixture)"]], error: true }] } satisfies KsqlExecuteResult;
      }
      return { ...base, kind: "statement", tables: [{ header: "Status", columnNames: ["status", "message"], values: [["SUCCESS", `${keyword} done (fixture)`]] }] } satisfies KsqlExecuteResult;
    }
    default: throw new Error(`unknown ksql method: ${method} (fixture)`);
  }
}
