// EACH FACE ITS OWN IDS. A face's parts can carry ids that other parts point
// at: a team's jersey picture its mask, clip and pattern (portraitJersey.ts),
// a uniform its clip and pattern (common/uniform.ts), faces.js's fade
// haircuts their shading ("a"). The same part in every face that wears it
// writes the same ids, and in a page an id points at the FIRST element with
// it, wherever it is: so every face in a team's jersey drew its jersey
// through the first face's mask. Where that face was out of sight (the live
// game's court, laid out but hidden, ahead of the box score), its mask drew
// nothing, and every face after it was drawn with no jersey. Renamed per
// drawing, a face's ids are its own, and nothing drawn elsewhere on the page
// can take its parts away.

let drawings = 0;

const URL_REF = /url\(\s*(["']?)#([^\s"')]+)\1\s*\)/g;

// The ids in this drawing (a face's svg, as faces.js wrote it) made its own,
// and everything in it that points at them pointed at the new ones.
export const ownIds = (root: Element) => {
	const named = root.querySelectorAll("[id]");
	if (named.length === 0) {
		return;
	}
	drawings += 1;
	const tag = `-f${drawings.toString(36)}`;
	const renamed = new Map<string, string>();
	for (const el of named) {
		const id = el.id;
		const next = renamed.get(id) ?? `${id}${tag}`;
		renamed.set(id, next);
		el.id = next;
	}
	for (const el of root.querySelectorAll("*")) {
		for (const attr of el.attributes) {
			const value = attr.value;
			if (!value.includes("#")) {
				continue;
			}
			let next = value.replace(URL_REF, (whole, quote: string, id: string) => {
				const to = renamed.get(id);
				return to === undefined ? whole : `url(${quote}#${to}${quote})`;
			});
			if (attr.localName === "href" && next.startsWith("#")) {
				const to = renamed.get(next.slice(1));
				if (to !== undefined) {
					next = `#${to}`;
				}
			}
			if (next !== value) {
				attr.value = next;
			}
		}
	}
};
