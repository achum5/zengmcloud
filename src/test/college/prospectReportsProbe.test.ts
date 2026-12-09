// Old AI draft prospect reports in a real league file (Alex 12-09): how many
// player notes lose one, and that nothing else in a note goes with them.
// Env: PROSPECT_FILE league .json.gz. Pure functions only, ~10 s.
import fs from "node:fs";
import zlib from "node:zlib";
import { assert, test } from "vitest";
import {
	hasReachedPros,
	isProspectReport,
	parseSeasonNote,
	withoutProspectReports,
} from "../../common/seasonNote.ts";

const FILE = process.env.PROSPECT_FILE;

test.skipIf(!FILE)("prospect reports in a league file", () => {
	const data = JSON.parse(zlib.gunzipSync(fs.readFileSync(FILE!)).toString());
	let notes = 0;
	let cleaned = 0;
	let emptied = 0;
	let reports = 0;
	let kept = 0;
	const byDistance = new Map<string, number>();
	for (const p of data.players) {
		if (!p.note) {
			continue;
		}
		notes += 1;
		const player = {
			draftYear: p.draft.year,
			reachedPros: hasReachedPros(p),
		};
		const sectionsOf = (note: string) =>
			parseSeasonNote(note).filter((s) => s.body !== "" || s.headline !== "");
		const before = sectionsOf(p.note);
		const after = withoutProspectReports(p.note, player) ?? "";
		const afterSections = sectionsOf(after);
		const dropped = before.filter((s) => isProspectReport(s, player));
		reports += dropped.length;
		kept += afterSections.length;
		// Everything that isn't a report survives, word for word.
		assert.strictEqual(afterSections.length, before.length - dropped.length);
		for (const s of before.filter((s) => !isProspectReport(s, player))) {
			assert.ok(after.includes(s.body), `${p.firstName} ${p.lastName}`);
		}
		for (const s of dropped) {
			const key = `${player.reachedPros ? "pro" : "pre-pro"} ${p.draft.year - s.season!}`;
			byDistance.set(key, (byDistance.get(key) ?? 0) + 1);
		}
		if (after !== p.note) {
			cleaned += 1;
			if (after === "") {
				emptied += 1;
			}
		}
		if (p.firstName === "Mikel" && p.lastName === "Brown Jr.") {
			console.log("Mikel Brown Jr. before:", p.note.slice(0, 80));
			console.log("Mikel Brown Jr. after:", JSON.stringify(after));
		}
	}
	console.log({ notes, cleaned, emptied, reports, sectionsKept: kept });
	console.log([...byDistance].sort());
});
