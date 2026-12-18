import { describe, expect, it } from "vitest";
import { formatBytes, formatTimestamp, parseList, toCsv } from "./adminFormat";

describe("adminFormat", () => {
  it("formats bytes with binary units", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(512)).toBe("512 B");
    expect(formatBytes(1536)).toBe("1.5 KiB");
    expect(formatBytes(5 * 1024 ** 3)).toBe("5.0 GiB");
    expect(formatBytes(-1)).toBe("—");
    expect(formatBytes(undefined)).toBe("—");
  });

  it("formats timestamps and keeps placeholders for missing values", () => {
    expect(formatTimestamp(undefined)).toBe("—");
    expect(formatTimestamp(0)).toBe("—");
    expect(formatTimestamp(1_700_000_000_000)).not.toBe("—");
  });

  it("parses comma and newline separated lists", () => {
    expect(parseList(" a, b\nc,,a ")).toEqual(["a", "b", "c"]);
    expect(parseList("")).toEqual([]);
  });

  it("builds escaped CSV", () => {
    const csv = toCsv([{ name: 'a,"b"', count: 3, tags: ["x", "y"] }], [
      { key: "name", label: "Name" },
      { key: "count", label: "Count" },
      { key: "tags", label: "Tags" },
    ]);
    expect(csv).toBe('Name,Count,Tags\n"a,""b""",3,x y\n');
  });
});
