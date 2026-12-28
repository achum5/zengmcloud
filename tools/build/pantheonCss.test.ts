import path from "node:path";
import { PurgeCSS } from "purgecss";
import { renderSync } from "sass-embedded";
import { assert, test } from "vitest";

// The live site's css keeps only the classes it finds written out in the
// code. The Pantheon's went live without the sizes of its levels, whose class
// names were put together (`pantheon-level-${i}`): faces as wide as they come.

const ROOT = path.join(import.meta.dirname, "../..");

const classesOf = (css: string) =>
	[...new Set(css.match(/\.pantheon[\w-]*/g))].sort();

test("the live site keeps every one of the Pantheon's classes", async () => {
	const css = renderSync({
		file: path.join(ROOT, "public/css/pantheon.scss"),
	}).css.toString();
	const [purged] = await new PurgeCSS().purge({
		content: [`${ROOT}/src/ui/views/**/*.tsx`],
		css: [{ raw: css }],
	});
	assert.isNotEmpty(classesOf(css));
	assert.deepStrictEqual(classesOf(purged!.css), classesOf(css));
}, 60_000);
