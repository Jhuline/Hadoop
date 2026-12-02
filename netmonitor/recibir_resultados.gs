function doPost(e) {
  const reply = (data) => ContentService
    .createTextOutput(JSON.stringify(data))
    .setMimeType(ContentService.MimeType.JSON);

  const properties = PropertiesService.getScriptProperties();
  const token = properties.getProperty("NETMONITOR_TOKEN");
  const sheetId = properties.getProperty("NETMONITOR_SHEET_ID");
  let request;
  try {
    request = JSON.parse(e.postData.contents);
  } catch (_) {
    return reply({ ok: false, error: "Solicitud inválida." });
  }
  if (!token || !sheetId || !request || request.token !== token) {
    return reply({ ok: false, error: "Acceso denegado." });
  }

  const countries = ["AR", "BR", "CL", "CO", "PE"];
  const rows = request.rows;
  if (!Array.isArray(rows) || rows.length !== countries.length ||
      rows.some((row) => !Array.isArray(row) || row.length !== 8) ||
      rows.map((row) => row[1]).sort().join(",") !== countries.join(",") ||
      rows.some((row) => typeof row[0] !== "string" ||
        !/^\d{4}-\d{2}-\d{2}T[\d:.]+(?:\+00:00|Z)$/.test(row[0]) ||
        row[0] !== rows[0][0] ||
        row.slice(2, 6).some((n) => !Number.isInteger(n) || n < 0) ||
        row[3] > row[2] || row[4] > row[3] || row[5] > row[4] ||
        ![row[6], row[7]].every((n, i) =>
          (i === 1 && n === "" && row[4] === 0) ||
          (typeof n === "number" && Number.isFinite(n) && n >= 0 && n <= 100)))) {
    return reply({ ok: false, error: "Los resultados tienen un formato inesperado." });
  }

  const lock = LockService.getScriptLock();
  lock.waitLock(15000);
  try {
    const sheet = SpreadsheetApp.openById(sheetId).getSheetByName("Resultados");
    if (!sheet) {
      return reply({ ok: false, error: "Falta la pestaña Resultados." });
    }
    const header = sheet.getRange("A1:H1").getDisplayValues()[0];
    if (header[1] !== "País" || header[6] !== "Sondas conectadas (%)" ||
        header[7] !== "IPv6 funcional (%)") {
      return reply({ ok: false, error: "Los encabezados de Resultados no coinciden." });
    }
    sheet.getRange(2, 1, rows.length, rows[0].length).setValues(rows);
    SpreadsheetApp.flush();
    return reply({ ok: true, rows: rows.length, captured_at_utc: rows[0][0] });
  } finally {
    lock.releaseLock();
  }
}
