import type {
	LeadInBarPiece,
	LeadInBars,
	LeadInBarStyle,
	LeadInMotion,
	LeadInOpen,
	ScoreBugStyle,
} from "../../../../common/types.ts";
import { leadInBarInMs, leadInBarOutMs } from "./leadInBarMoves.ts";
import type { FrontOwn } from "./leadInFront.ts";
import { BUILT_IN_SKIN, cardFontsOf, cardSkinOf } from "./leadInSkin.ts";

// A BROADCAST'S OWN OPENING (see LeadInOpen): the one its file gives it - or,
// for one whose file hasn't any, made of what it has: its mark on its own
// color, then the two teams' sides in the colors and lettering it writes them
// in. A game on no broadcast has the lead-in's own (LeadInDoors.tsx).

const EASE = "cubic-bezier(.16,.84,.3,1)";
const W = 1920;
const H = 1080;

const slid = (x: number, from: number, ms: number): LeadInMotion => ({
	moves: [
		...(from > 0 ? [{ t: 0, x, opacity: 0 }] : []),
		{ t: from, x, opacity: 1, ease: EASE },
		{ t: from + ms, x: 0, opacity: 1 },
	],
});
const away = (x: number, ms: number): LeadInMotion => ({
	moves: [
		{ t: 0, x: 0, ease: "cubic-bezier(.6,0,.9,.6)" },
		{ t: ms, x },
	],
});
const rises = (from: number, scale = 0.94): LeadInMotion => ({
	moves: [
		{ t: 0, opacity: 0, scale },
		{ t: from, opacity: 0, scale, ease: EASE },
		{ t: from + 420, opacity: 1, scale: 1 },
	],
});
const fades: LeadInMotion = {
	moves: [
		{ t: 0, opacity: 1 },
		{ t: 200, opacity: 0 },
	],
};

// (Drawn in the teams' colors as its broadcast has them, on its other
// graphics, where it says none of its own.)
export const inTeamColors = (
	style: LeadInBarStyle | undefined,
	bars: LeadInBars | undefined,
): LeadInBarStyle | undefined => {
	const teamColors = style?.teamColors ?? cardSkinOf(bars)?.teamColors;
	return style && teamColors ? { ...style, teamColors } : style;
};

export type OpenOf = {
	bars: LeadInBars | undefined;
	bug: ScoreBugStyle | null | undefined;
	// Its logo, where it is a network's: as it is, and as it goes on dark.
	logo?: string;
	logoDark?: string;
	// Whether the game has a line of its own (see LeadInBars' matchupTitled).
	titled?: boolean;
};

const madeOpen = ({ bars, bug, logo, logoDark }: OpenOf): LeadInOpen => {
	const own = cardSkinOf(bars);
	const skin = { ...BUILT_IN_SKIN, ...own };
	const fonts = own ? cardFontsOf(own, bars) : (bug?.fonts ?? []);
	const lettered = own?.font ?? bug?.font;
	const base = {
		width: W,
		height: H,
		font: lettered ?? skin.font,
		...(fonts.length > 0 ? { fonts } : {}),
		...((own?.teamColors ?? bug?.teamColors)
			? { teamColors: own?.teamColors ?? bug!.teamColors! }
			: {}),
	};
	const mark = own?.mark ?? logoDark ?? logo;
	// (On what it was made to go on.)
	const under =
		own?.mark || logoDark ? skin.head : logo ? "#f2f4f7" : skin.head;
	const caps = skin.upper ? { upper: true } : {};

	const side = (k: "away" | "home"): LeadInBarPiece[] => {
		const left = k === "away";
		const off = left ? -1700 : 1700;
		const x = left ? 130 : 1110;
		const by = left ? 0 : 110;
		return [
			{
				show: "box",
				x: left ? -720 : 900,
				y: -200,
				w: 1740,
				h: 1480,
				background: `linear-gradient(${left ? 100 : 260}deg, color-mix(in srgb, ${k}0 55%, #000) 0%, ${k}0 62%, color-mix(in srgb, ${k}0 72%, #000) 100%)`,
				clip: left
					? "polygon(0 0, 100% 0, 93.2% 100%, 0 100%)"
					: "polygon(6.8% 0, 100% 0, 100% 100%, 0 100%)",
				bleeds: true,
				in: slid(off, by, 520),
				out: away(off, 480),
			},
			{
				show: "logo",
				side: k,
				x: x + 90,
				y: 190,
				w: 500,
				h: 470,
				shadow: "0 10px 26px rgba(0,0,0,0.45)",
				in: slid(off, by + 160, 560),
				out: away(off, 420),
				loop: {
					moves: [
						{ t: 0, scale: 1, ease: "ease-in-out" },
						{ t: 5000, scale: 1.05 },
					],
				},
			},
			{
				show: "text",
				side: k,
				text: "{poll}{region}",
				x,
				y: 700,
				w: 680,
				h: 60,
				size: 46,
				align: "center",
				color: `${k}Ink`,
				opacity: 0.86,
				...caps,
				in: rises(by + 420),
				out: fades,
			},
			{
				show: "text",
				side: k,
				text: "{name}",
				x,
				y: 762,
				w: 680,
				h: 120,
				size: 108,
				align: "center",
				color: `${k}Ink`,
				...caps,
				in: rises(by + 480),
				out: fades,
			},
			{
				show: "text",
				side: k,
				text: "{rec}",
				x,
				y: 890,
				w: 680,
				h: 60,
				size: 48,
				align: "center",
				color: `${k}Ink`,
				opacity: 0.86,
				in: rises(by + 540),
				out: fades,
			},
		];
	};
	return {
		...(mark
			? {
					title: {
						...base,
						ms: 2200,
						background: under,
						pieces: [
							{
								show: "box",
								x: -400,
								y: -300,
								w: 2720,
								h: 1680,
								background:
									"radial-gradient(50% 50% at 50% 50%, rgba(255,255,255,0.16), rgba(0,0,0,0) 70%), linear-gradient(180deg, rgba(0,0,0,0) 55%, rgba(0,0,0,0.35))",
								bleeds: true,
							},
							{
								show: "image",
								image: mark,
								x: 510,
								y: 290,
								w: 900,
								h: 500,
								in: {
									moves: [
										{ t: 0, opacity: 0, scale: 1.7, ease: EASE },
										{ t: 460, opacity: 1, scale: 1, ease: "linear" },
										{ t: 2600, scale: 1.06 },
									],
								},
							},
							{
								show: "box",
								x: -1400,
								y: -300,
								w: 900,
								h: 1680,
								background:
									"linear-gradient(100deg, rgba(255,255,255,0) 20%, rgba(255,255,255,0.32) 50%, rgba(255,255,255,0) 80%)",
								bleeds: true,
								in: {
									moves: [
										{ t: 0, x: 0 },
										{ t: 420, x: 0, ease: "ease-in-out" },
										{ t: 1500, x: 3900 },
									],
								},
							},
						],
					} satisfies LeadInBarStyle,
				}
			: {}),
		hold: {
			...base,
			pieces: [
				...side("away"),
				...side("home"),
				{
					show: mark ? "image" : "text",
					...(mark ? { image: mark } : { text: "AT", size: 64 }),
					x: mark ? 830 : 890,
					y: mark ? 455 : 470,
					w: mark ? 260 : 140,
					h: mark ? 170 : 140,
					align: "center",
					background: under,
					color: skin.headInk,
					pad: [0, 0],
					radius: mark ? 14 : 70,
					in: rises(520, 0.6),
					out: fades,
				},
				{
					show: "text",
					text: "{arena} |· {city}, {state}",
					x: 460,
					y: 978,
					w: 1000,
					h: 60,
					size: 34,
					align: "center",
					color: "#ffffff",
					shadow: "0 2px 8px rgba(0,0,0,0.7)",
					...caps,
					in: rises(760),
					out: fades,
				},
			],
		},
	};
};

export const matchupBarOf = (
	bars: LeadInBars | undefined,
	titled: boolean,
): LeadInBarStyle | undefined =>
	titled && bars?.matchupTitled
		? bars.matchupTitled
		: (bars?.matchup ?? bars?.matchupTitled);

// (`bar`: what holds is its matchup bar, where a bar goes, not all over the
// picture.)
export type BroadcastOpen = LeadInOpen & { bar?: true };
export const broadcastOpenOf = (of: OpenOf): BroadcastOpen | undefined => {
	const own = of.bars?.open;
	const bar =
		own?.over && !own.hold
			? matchupBarOf(of.bars, of.titled ?? false)
			: undefined;
	if (!own?.title && !own?.hold && !bar) {
		return of.bars || of.bug ? madeOpen(of) : undefined;
	}
	const title = inTeamColors(own!.title, of.bars);
	const hold = inTeamColors(own!.hold ?? bar, of.bars);
	return {
		...own,
		...(title ? { title } : {}),
		...(hold ? { hold } : {}),
		...(bar ? { bar: true } : {}),
	};
};

// Its parts as they go up: with no picture of the teams of its own, its
// title is what holds.
export type OpenParts = {
	title?: LeadInBarStyle;
	hold: LeadInBarStyle;
	over?: "city";
	image?: string;
	bar?: true;
};
// (A part with no way to go: faded out.)
const GOES: LeadInMotion = {
	moves: [
		{ t: 0, opacity: 1, ease: "ease-in" },
		{ t: 420, opacity: 0 },
	],
};
export const openParts = (open: BroadcastOpen): OpenParts => {
	const hold = (open.hold ?? open.title)!;
	return {
		...(open.hold && open.title ? { title: open.title } : {}),
		hold: leadInBarOutMs(hold) > 0 ? hold : { ...hold, out: GOES },
		...(open.over ? { over: open.over } : {}),
		...(open.image ? { image: open.image } : {}),
		...(open.bar ? { bar: true } : {}),
	};
};

// How long each takes (ms): see FrontOwn.
const TITLE_MS = 2600;
// (A matchup bar: up as long as it takes to read, at least.)
const BAR_MS = 2600;
export const openTimes = ({ title, hold, bar }: OpenParts): FrontOwn => {
	const shut = Math.min(1400, Math.max(400, leadInBarInMs(hold)));
	return {
		title: title ? (title.ms ?? TITLE_MS) : 0,
		shut,
		open: Math.min(1200, Math.max(300, leadInBarOutMs(hold))),
		...(bar
			? { hold: BAR_MS }
			: hold.ms === undefined
				? {}
				: { hold: Math.max(0, hold.ms - shut) }),
	};
};
