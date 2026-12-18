// @vitest-environment happy-dom
import { beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import CelFilterEditor from "./CelFilterEditor.vue";
import { setKafkaConnectionId } from "../lib/api";
import { setWorkbenchLocale, t } from "../lib/i18n";

const invoke = vi.fn();

beforeEach(() => {
  setWorkbenchLocale("en"); setKafkaConnectionId("conn");
  invoke.mockReset();
  window.dbxPlugin = { invoke } as unknown as DbxPluginApi;
});

function mountEditor(script = 'record.value.status == "FAILED"') {
  return mount(CelFilterEditor, { props: { modelValue: script, "onUpdate:modelValue": vi.fn() } });
}

describe("CelFilterEditor", () => {
  it("tests the script on the sample through the backend", async () => {
    invoke.mockResolvedValue({ result: true });
    const editor = mountEditor();
    await editor.find(".cel-test-toggle").trigger("click");
    const inputs = editor.findAll(".cel-test input");
    await inputs[0].setValue("k1");
    await inputs[1].setValue('{"trace":"x"}');
    await editor.find(".cel-run").trigger("click");
    await flushPromises();
    expect(invoke).toHaveBeenCalledWith("kafka/messages/filter/test", expect.objectContaining({
      connectionId: "conn", filterCode: 'record.value.status == "FAILED"', key: "k1", value: '{"status":"FAILED"}', headers: { trace: "x" },
    }));
    expect(editor.find("[role=status]").text()).toBe(t("cel.matched"));
  });

  it("shows backend errors inline and rejects non-string headers locally", async () => {
    invoke.mockResolvedValue({ result: false, error: "celFilter: Syntax error" });
    const editor = mountEditor("record.value ==");
    await editor.find(".cel-test-toggle").trigger("click");
    await editor.find(".cel-run").trigger("click");
    await flushPromises();
    expect(editor.find("[role=status]").text()).toContain("Syntax error");
    const inputs = editor.findAll(".cel-test input");
    await inputs[inputs.length - 1].setValue('{"n":1}');
    await editor.find(".cel-run").trigger("click");
    await flushPromises();
    expect(editor.find("[role=status]").text()).toBe(t("cel.headersInvalid"));
    expect(invoke).toHaveBeenCalledTimes(1);
  });

  it("disables testing without a script", async () => {
    const editor = mountEditor("  ");
    await editor.find(".cel-test-toggle").trigger("click");
    expect(editor.find(".cel-run").attributes("disabled")).toBeDefined();
  });
});
