import { display, generate, svgs } from "facesjs";
import { assert, test } from "vitest";
import { ownIds } from "./faceIds.ts";

// Two faces in the same jersey (one with a mask, clip and pattern, as a
// team's jersey picture has) and the same fade haircut: each drawing's ids
// its own, and everything in it pointing inside it.

const JERSEY = "zzTestJersey";
(svgs.jersey as unknown as Record<string, string>)[JERSEY] =
	'<defs><mask id="zzm"><path fill="#fff" d="M0 0h400v600H0z"/></mask>' +
	'<pattern id="zzp" width="10" height="10"><path d="M0 0h5v5H0z"/></pattern>' +
	'<clipPath id="zzc"><path d="M0 0h400v600H0z"/></clipPath></defs>' +
	'<g mask="url(#zzm)" clip-path="url( \'#zzc\' )"><path style="fill:url(#zzp);stroke:#000" d="M100 500h200v100H100z"/></g>' +
	'<use href="#zzc"/>';

const drawn = () => {
	const box = document.createElement("div");
	document.body.append(box);
	const face = generate();
	face.jersey.id = JERSEY;
	face.hair.id = "short-fade";
	display(box, face);
	ownIds(box);
	return box;
};

const refsOf = (box: Element) => {
	const refs: string[] = [];
	for (const el of box.querySelectorAll("*")) {
		for (const attr of el.attributes) {
			for (const m of attr.value.matchAll(/url\(\s*["']?#([^\s"')]+)/g)) {
				refs.push(m[1]!);
			}
			if (attr.localName === "href" && attr.value.startsWith("#")) {
				refs.push(attr.value.slice(1));
			}
		}
	}
	return refs;
};

test("each face drawn has ids of its own, pointed at from inside it", () => {
	const a = drawn();
	const b = drawn();
	const idsA = [...a.querySelectorAll("[id]")].map((el) => el.id);
	const idsB = [...b.querySelectorAll("[id]")].map((el) => el.id);
	// The jersey's three and the haircut's shading, in each.
	assert.isAtLeast(idsA.length, 4);
	for (const id of idsA) {
		assert.notInclude(idsB, id);
		assert.notInclude(["zzm", "zzp", "zzc", "a"], id);
	}
	for (const [box, ids] of [
		[a, idsA],
		[b, idsB],
	] as const) {
		const refs = refsOf(box);
		// mask, clip-path, fill (in a style), use, the haircut's fill.
		assert.isAtLeast(refs.length, 5);
		for (const ref of refs) {
			assert.include(ids, ref);
		}
	}
	a.remove();
	b.remove();
});

test("a face with no ids is left as drawn", () => {
	const box = document.createElement("div");
	document.body.append(box);
	const face = generate();
	face.hair.id = "short";
	face.jersey.id = "jersey";
	display(box, face);
	const before = box.innerHTML;
	ownIds(box);
	assert.strictEqual(box.innerHTML, before);
	box.remove();
});
