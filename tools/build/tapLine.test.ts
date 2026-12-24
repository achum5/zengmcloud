import path from "node:path";
import { browserslistToTargets, transform } from "lightningcss";
import { PurgeCSS } from "purgecss";
import { renderSync } from "sass-embedded";
import { assert, beforeAll, test } from "vitest";
import { getBrowserslist } from "../lib/browserslist.ts";

// A phone's line under whatever is tapped (TAPPED, in public/css/hover.scss)
// has gone missing twice: here as the live site gets it, purged and minified.

const ROOT = path.join(import.meta.dirname, "../..");

let block = "";

beforeAll(async () => {
	const css = renderSync({
		file: path.join(ROOT, "public/css/hover.scss"),
	}).css.toString();
	const [purged] = await new PurgeCSS().purge({
		content: [`${ROOT}/src/ui/**/*.tsx`],
		css: [{ raw: css }],
	});
	const { code } = transform({
		filename: "hover.css",
		code: Buffer.from(purged!.css),
		minify: true,
		targets: browserslistToTargets(getBrowserslist()),
	});
	const live = code.toString();
	const start = live.lastIndexOf("@media (hover:none),(pointer:coarse){");
	assert.notStrictEqual(start, -1, "no rules for a touch screen");
	block = live.slice(start);
}, 60_000);

test("every link gets the line when tapped, whatever its own class says", () => {
	const rule = block.match(/a:not\([^{]*:hover[^{]*{([^}]*)}/);
	assert(rule, "no rule for links");
	assert.match(rule[1]!, /text-decoration-line:underline!important/);
	// (BBGM's own line, not the faint one a mouse gets.)
	assert.match(rule[1]!, /text-decoration-color:currentcolor!important/i);
	// (A logo or a face and its name are one link: it gets the line too.)
	assert.notMatch(rule[0], /lift-/);
});

test("a card's name gets the line when the card is tapped", () => {
	for (const selector of [
		"a.hub-game-words:hover .hub-game-name",
		"a.lh-gc-team:hover .lh-gc-name",
		"a.ps-team:hover .ps-team-name",
		"a.recap-day-game:hover .recap-day-abbrev",
		"a.gt:hover .gt-opp",
	]) {
		assert.include(block, selector);
	}
});
