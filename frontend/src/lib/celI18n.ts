// CEL smart filter (kafbat parity) 文案七语全量维护；新增 key 时七个 locale 同步补齐。
const en = {
  title: "Smart filter (CEL)",
  help: "Variables: record.key, record.value (parsed JSON or text), record.keyAsText, record.valueAsText, record.headers, record.partition, record.offset, record.timestampMs",
  test: "Test filter", sampleKey: "Sample key", sampleValue: "Sample value", sampleHeaders: "Sample headers (JSON object)",
  run: "Run test", matched: "Matches", notMatched: "Does not match", headersInvalid: "Headers must be a JSON object with string values",
  filterErrors: "{count} records could not be evaluated by the smart filter and were skipped",
};
export const celMessages = {
  en,
  "zh-CN": {
    title: "智能过滤（CEL）",
    help: "变量：record.key、record.value（JSON 解析结果或文本）、record.keyAsText、record.valueAsText、record.headers、record.partition、record.offset、record.timestampMs",
    test: "测试过滤器", sampleKey: "示例 Key", sampleValue: "示例 Value", sampleHeaders: "示例 Headers（JSON 对象）",
    run: "运行测试", matched: "匹配", notMatched: "不匹配", headersInvalid: "Headers 必须是值为字符串的 JSON 对象",
    filterErrors: "{count} 条记录无法被智能过滤器求值，已跳过",
  },
  "zh-TW": {
    title: "智慧過濾（CEL）",
    help: "變數：record.key、record.value（JSON 解析結果或文字）、record.keyAsText、record.valueAsText、record.headers、record.partition、record.offset、record.timestampMs",
    test: "測試過濾器", sampleKey: "範例 Key", sampleValue: "範例 Value", sampleHeaders: "範例 Headers（JSON 物件）",
    run: "執行測試", matched: "符合", notMatched: "不符合", headersInvalid: "Headers 必須是值為字串的 JSON 物件",
    filterErrors: "{count} 筆記錄無法由智慧過濾器求值，已略過",
  },
  es: {
    title: "Filtro inteligente (CEL)",
    help: "Variables: record.key, record.value (JSON analizado o texto), record.keyAsText, record.valueAsText, record.headers, record.partition, record.offset, record.timestampMs",
    test: "Probar filtro", sampleKey: "Clave de ejemplo", sampleValue: "Valor de ejemplo", sampleHeaders: "Headers de ejemplo (objeto JSON)",
    run: "Ejecutar prueba", matched: "Coincide", notMatched: "No coincide", headersInvalid: "Los headers deben ser un objeto JSON con valores de texto",
    filterErrors: "{count} registros no se pudieron evaluar con el filtro inteligente y se omitieron",
  },
  it: {
    title: "Filtro intelligente (CEL)",
    help: "Variabili: record.key, record.value (JSON analizzato o testo), record.keyAsText, record.valueAsText, record.headers, record.partition, record.offset, record.timestampMs",
    test: "Prova filtro", sampleKey: "Chiave di esempio", sampleValue: "Valore di esempio", sampleHeaders: "Header di esempio (oggetto JSON)",
    run: "Esegui prova", matched: "Corrisponde", notMatched: "Non corrisponde", headersInvalid: "Gli header devono essere un oggetto JSON con valori stringa",
    filterErrors: "{count} record non valutabili dal filtro intelligente sono stati saltati",
  },
  ja: {
    title: "スマートフィルター (CEL)",
    help: "変数: record.key、record.value (JSON 解析結果またはテキスト)、record.keyAsText、record.valueAsText、record.headers、record.partition、record.offset、record.timestampMs",
    test: "フィルターをテスト", sampleKey: "サンプルキー", sampleValue: "サンプル値", sampleHeaders: "サンプルヘッダー (JSON オブジェクト)",
    run: "テストを実行", matched: "一致", notMatched: "不一致", headersInvalid: "ヘッダーは文字列値の JSON オブジェクトである必要があります",
    filterErrors: "スマートフィルターで評価できなかった {count} 件のレコードをスキップしました",
  },
  "pt-BR": {
    title: "Filtro inteligente (CEL)",
    help: "Variáveis: record.key, record.value (JSON analisado ou texto), record.keyAsText, record.valueAsText, record.headers, record.partition, record.offset, record.timestampMs",
    test: "Testar filtro", sampleKey: "Chave de exemplo", sampleValue: "Valor de exemplo", sampleHeaders: "Headers de exemplo (objeto JSON)",
    run: "Executar teste", matched: "Corresponde", notMatched: "Não corresponde", headersInvalid: "Os headers devem ser um objeto JSON com valores de texto",
    filterErrors: "{count} registros não puderam ser avaliados pelo filtro inteligente e foram ignorados",
  },
};
