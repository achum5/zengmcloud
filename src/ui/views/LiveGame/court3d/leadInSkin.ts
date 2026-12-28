import type { Backdrop } from "../../../util/logoOnColor.ts";
import type { LeadInBars, LeadInCardSkin } from "../../../../common/types.ts";
import { lightness } from "./figure.ts";
import type { LeadInTeam } from "./LeadIn.tsx";

// A BROADCAST'S LOOK (see LeadInCardSkin) for what the lead-in puts up of its
// own: its story cards, and whatever its broadcast has no graphic for.

// THE GAME'S OWN LOOK (its own lead-in's: see LeadIn.tsx), and what a
// broadcast's leaves out.
export const BUILT_IN_SKIN: Required<
	Omit<LeadInCardSkin, "fonts" | "teamColors" | "image" | "imageSize" | "mark">
> = {
	font: '"Lead In Heavy", system-ui, sans-serif',
	bodyFont: '"Lead In Bold", system-ui, sans-serif',
	upper: true,
	italic: false,
	spacing: 0.06,
	fontScale: 1,
	background: "rgba(13, 21, 32, 0.94)",
	imageOpacity: 1,
	radius: 0,
	border: "none",
	shadow: "0 0.5em 1.8em rgba(0,0,0,0.6)",
	ink: "#e9edf2",
	dim: "#9fb0c4",
	head: "#0d1520",
	headInk: "#e9edf2",
	edge: "#f37a1f",
	rule: "rgba(255,255,255,0.1)",
	team: "linear-gradient(180deg, teamMain, color-mix(in srgb, teamMain 55%, #000))",
	teamInk: "teamMainInk",
	lead: "teamMain",
	leadInk: "teamMainInk",
	meter: "teamMain",
	track: "rgba(255,255,255,0.08)",
	label: "transparent",
	labelInk: "#9fb0c4",
};

// A broadcast's look for its cards: its own if it has one, else made from
// its bars (their font and team colors on the game's own card).
export const cardSkinOf = (
	bars: LeadInBars | undefined,
): LeadInCardSkin | undefined => {
	if (!bars) {
		return undefined;
	}
	const bar =
		bars.matchup ??
		bars.matchupTitled ??
		bars.lineups ??
		bars.starters ??
		bars.startersAway;
	const made: LeadInCardSkin | undefined = bar
		? {
				...(bar.font ? { font: bar.font } : {}),
				...(bar.teamColors ? { teamColors: bar.teamColors } : {}),
			}
		: undefined;
	// (Its own look, in its bars' team colors where it has none of its own.)
	return bars.cards
		? {
				...(made?.teamColors ? { teamColors: made.teamColors } : {}),
				...bars.cards,
			}
		: made;
};

// A color of its look, the names in it for a side's own (see LeadInCardSkin)
// that side's: the broadcast's for that team where it has them.
export const paintFor = (
	c: string,
	skin: LeadInCardSkin | undefined,
	t: LeadInTeam | undefined,
): string => {
	const by = skin?.teamColors;
	const cs: readonly string[] | undefined =
		t?.abbrev !== undefined && by && Object.hasOwn(by, t.abbrev)
			? by[t.abbrev]
			: t?.colors;
	return c.replace(new RegExp(TOKEN.source, "g"), (_, which: string) => {
		if (which === "Main") {
			return mainOf(cs);
		}
		if (which === "MainInk") {
			return inkOn(mainOf(cs));
		}
		const first = cs?.[0] ?? "#2a3a52";
		return which === "Ink" ? inkOn(first) : (cs?.[Number(which)] ?? first);
	});
};

// The fonts its look names, from its own or its bars'.
export const cardFontsOf = (
	skin: LeadInCardSkin | undefined,
	bars: LeadInBars | undefined,
) => {
	const named = new Set([skin?.font, skin?.bodyFont].filter(Boolean));
	const all = [
		...(skin?.fonts ?? []),
		...Object.values(bars ?? {}).flatMap((b) =>
			b && "fonts" in b && Array.isArray(b.fonts) ? b.fonts : [],
		),
	];
	const out: { name: string; src: string }[] = [];
	for (const f of all) {
		if (named.has(f.name) && !out.some((o) => o.name === f.name)) {
			out.push(f);
		}
	}
	return out;
};

const TOKEN = /(?<![\w./-])team(Main|MainInk|Ink|[0-3])(?![\w.-])/;
// (Its first color - or, near black or near white, its second.)
const mainOf = (c: readonly string[] | undefined) => {
	const first = c?.[0] ?? "#2a3a52";
	const l = lightness(first);
	return (l < 0.1 || l > 0.85) && c?.[1] ? c[1] : first;
};
const inkOn = (c: string) => (lightness(c) > 0.62 ? "#111111" : "#ffffff");

// What a side's logo sits on, for keeping it in sight there (see
// logoOnColor.ts): its band's `team` paint, over the card's own.
export const crestOn = (
	team: string | undefined,
	card: string | undefined,
): Backdrop => ({
	layers: [card, team].flatMap((background) =>
		background ? [{ x: 0, y: 0, w: 1, h: 1, background }] : [],
	),
	at: { x: 0.1, y: 0.1, w: 0.8, h: 0.8 },
});
