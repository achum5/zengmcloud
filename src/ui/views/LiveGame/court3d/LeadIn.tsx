import type { FaceConfig } from "facesjs";
import { useLogoOnColor } from "../../../util/logoOnColor.ts";
import {
	useEffect,
	useMemo,
	useRef,
	useState,
	type ReactNode,
	type RefObject,
} from "react";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import { lightness, shade } from "./colors.ts";
import type { LeadInBars, LeadInCardSkin } from "../../../../common/types.ts";
import {
	calledAt,
	cardOf,
	featSoon,
	graphicAt,
	leadInCalls,
	type LeadInCall,
	type LeadInGraphic,
	type LeadInPace,
	type LeadInWipe as WipeOn,
	WIPE_MS,
	wipeAt,
} from "./leadInTimes.ts";
import { LeadInFeature, LeadInName, LeadInWipe } from "./LeadInFeature.tsx";
import { LeadInBar, type BarState, type LeadInSite } from "./LeadInBar.tsx";
import { leadInBarOutMs } from "./leadInBarMoves.ts";
import { inTeamColors, matchupBarOf } from "./broadcastOpen.ts";
import type { OpenInfo } from "./LeadInDoors.tsx";
import { LeadInStoryCard } from "./LeadInCard.tsx";
import {
	BUILT_IN_SKIN,
	cardFontsOf,
	cardSkinOf,
	paintFor,
} from "./leadInSkin.ts";
import { addFonts, family } from "./CustomScoreBug.tsx";
import type {
	LeadInCard as LeadInCardData,
	StarLately,
} from "../../../../common/leadInCards.ts";
import { faceBox, headBox } from "./headBox.ts";

// THE BROADCAST'S LEAD-IN, its graphics (the shots: leadIn.ts, and
// leadInFront.ts before the arena): the matchup bar under the look over the
// building; the story cards; each side's star's name
// under him, in close, and his own card (LeadInFeature.tsx); each side's
// starters across the bottom. A college game's and a pro one's. The game's own look,
// nothing of a real network's (a network's own comes with the league's
// file).

export type LeadInTeam = {
	abbrev?: string;
	region?: string;
	name?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	rank?: number;
	record?: string;
	// A school's conference ("Big Ten"), and its record in it ("5-0" - none
	// before its first conference game).
	conf?: string;
	confRecord?: string;
	// A pro team's place ("3rd West"): in its conference ("3rd"), and which
	// ("West").
	place?: string;
	ord?: string;
	group?: string;
};

// What follows its record, in parentheses: a school's conference record, a
// pro team's place.
const recordLine = (t: LeadInTeam | undefined) =>
	[t?.record, (t?.confRecord ?? t?.place) && `(${t?.confRecord ?? t?.place})`]
		.filter(Boolean)
		.join(" ");

export type LeadInStarter = {
	pid: number;
	name: string;
	jerseyNumber?: string;
	// "FR" to "5TH" (a college man's); his position (a pro's).
	cls?: string;
	pos?: string;
	// Inches.
	hgt?: number;
	face?: FaceConfig;
	imgURL?: string;
	// His headshot off his 3D man (see leadInHeads.ts), once taken.
	head?: string;
	colors?: [string, string, string];
	jersey?: string;
	// The team whose look those are, and the season (its jersey picture then,
	// see MyFace).
	tid?: number;
	season?: number;
	// A side's star's, on his own card (see LeadInStar).
	portrait?: string;
	sub?: string;
	label?: string;
	rows?: LeadInStar["rows"];
	lately?: LeadInStar["lately"];
};

// A side's star, in close and on his own card (see LeadInFeature.tsx).
export type LeadInStar = Pick<
	LeadInStarter,
	| "pid"
	| "name"
	| "jerseyNumber"
	| "face"
	| "imgURL"
	| "head"
	| "colors"
	| "jersey"
	| "tid"
	| "season"
> & {
	// His position, his class.
	sub?: string;
	// What his figures are of ("This season" - none: who he is), and each
	// with its place in the league, if it has one worth saying.
	label?: string;
	rows: { label: string; v: string; note?: string }[];
	// Under his name as he warms up: what he has done lately (see
	// common/leadInCards.ts StarLately).
	lately?: Partial<StarLately> & Pick<StarLately, "figs">;
	// Him, from the thigh up, off his 3D man, once taken (see leadInHeads.ts
	// portraitFrame).
	portrait?: string;
};

export type LeadInInfo = {
	// "college" or "pro": the open's title ("College Basketball"; a pro
	// game's "<league name> Basketball", "Pro Basketball" with none).
	level: "college" | "pro";
	// The pro league's own name (League Settings or Real Team Info's
	// leagueNames, e.g. "NBA"; none: "Pro").
	leagueName?: string;
	// Road first.
	teams: [LeadInTeam | undefined, LeadInTeam | undefined];
	// Over the matchup bar: the game's conference, event or round ("": none).
	title: string;
	starters: [LeadInStarter[], LeadInStarter[]];
	stars?: [LeadInStar | undefined, LeadInStar | undefined];
	// The league's own logo, on the open's game ball.
	leagueLogo?: string;
	// The game's network's own bars, if its file has any; over them, the
	// game's own line (its event, round or conference tournament - "": none);
	// where it's played.
	bars?: LeadInBars;
	barTitle?: string;
	site?: LeadInSite;
	// Its story cards, in the order they go up (see common/leadInCards.ts).
	cards?: LeadInCardData[];
};

const HEAVY = "Lead In Heavy";
const BOLD = "Lead In Bold";
const FONT_SRC: [string, string][] = [
	[
		HEAVY,
		"/fonts/saira-extra-condensed/saira-extra-condensed-latin-800-normal.woff2",
	],
	[
		BOLD,
		"/fonts/saira-extra-condensed/saira-extra-condensed-latin-700-normal.woff2",
	],
];
let fontsAsked = false;
export const askFonts = () => {
	if (fontsAsked || typeof FontFace === "undefined") {
		return;
	}
	fontsAsked = true;
	for (const [name, src] of FONT_SRC) {
		const face = new FontFace(name, `url("${src}")`);
		face
			.load()
			.then(() => document.fonts.add(face))
			.catch(() => {});
	}
};
const SANS = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
const heavy = `"${HEAVY}", ${SANS}`;
const bold = `"${BOLD}", ${SANS}`;

const LIGHT = "#e9edf2";
const EDGE = "#f37a1f";

// A school's color on the graphics: its first - or, near black or near
// white, its second.
const mainOf = (t: LeadInTeam | undefined) => {
	const c = t?.colors?.[0] ?? "#2a3a52";
	const l = lightness(c);
	return (l < 0.1 || l > 0.85) && t?.colors?.[1] ? t.colors[1] : c;
};
const inkOn = (bg: string) => (lightness(bg) > 0.62 ? "#111" : "#fff");

// A headshot in the built-in starters' box (see leadInHeads.ts): his head
// BOX_SPAN of its radius across the box, the foot of his chin BOX_CHIN of
// the way down it.
const BOX_SPAN = 4.55;
const BOX_CHIN = 0.62;
const pct = (b: {
	left: number;
	top: number;
	width: number;
	height: number;
}) => ({
	left: `${b.left}%`,
	top: `${b.top}%`,
	width: `${b.width}%`,
	height: `${b.height}%`,
});
const CLASS_WORDS: Record<string, string> = {
	FR: "Freshman",
	SO: "Sophomore",
	JR: "Junior",
	SR: "Senior",
	"5TH": "5th Year",
};
const heightOf = (inches: number | undefined) => {
	if (inches === undefined || !Number.isFinite(inches) || inches <= 0) {
		return undefined;
	}
	const r = Math.round(inches);
	return `${Math.floor(r / 12)}'${r % 12}"`;
};
const splitName = (name: string): [string, string] => {
	const n = name.trim();
	const i = n.indexOf(" ");
	return i < 0 ? ["", n] : [n.slice(0, i), n.slice(i + 1)];
};
const schoolName = (t: LeadInTeam | undefined) =>
	t?.region || t?.name || t?.abbrev || "";

const Logo = ({
	t,
	size,
	on,
}: {
	t: LeadInTeam | undefined;
	size: string;
	// Its team's color under it (see logoOnColor.ts).
	on?: string;
}) => {
	const src = useLogoOnColor(t?.imgURL ?? t?.imgURLSmall, on);
	return src ? (
		<img
			src={src}
			alt={t?.abbrev ?? ""}
			style={{
				width: size,
				height: size,
				objectFit: "contain",
				flex: "none",
				filter: "drop-shadow(0 0.08em 0.2em rgba(0,0,0,0.5))",
			}}
		/>
	) : (
		<span
			style={{
				width: size,
				height: size,
				flex: "none",
				display: "flex",
				alignItems: "center",
				justifyContent: "center",
				fontFamily: heavy,
				fontSize: `calc(${size} * 0.42)`,
				color: inkOn(mainOf(t)),
			}}
		>
			{t?.abbrev ?? ""}
		</span>
	);
};

// What the lead-in's title and doors have to put up (see LeadInDoors.tsx).
export const openOf = (info: LeadInInfo): OpenInfo => {
	const teamOf = (t: LeadInTeam | undefined): OpenInfo["teams"][number] => ({
		name: schoolName(t),
		...(t?.rank !== undefined ? { rank: t.rank } : {}),
		line: recordLine(t),
		color: mainOf(t),
		...(t?.imgURL || t?.imgURLSmall ? { logo: t.imgURL ?? t.imgURLSmall } : {}),
		...(t?.abbrev ? { abbrev: t.abbrev } : {}),
	});
	return {
		title:
			info.level === "college"
				? ["College", "Basketball"]
				: [info.leagueName?.trim() || "Pro", "Basketball"],
		...(info.leagueLogo ? { leagueLogo: info.leagueLogo } : {}),
		teams: [teamOf(info.teams[0]), teamOf(info.teams[1])],
	};
};

// What the two bars below are drawn in: the game's own look, or a
// broadcast's.
const lookOf = (own: LeadInCardSkin | undefined) => {
	const skin = { ...BUILT_IN_SKIN, ...own };
	return {
		...skin,
		font: family(skin.font),
		body: family(skin.bodyFont),
		scale: skin.fontScale,
		caps: skin.upper ? ("uppercase" as const) : undefined,
	};
};

// THE MATCHUP BAR, low in the picture.
// (`skin`: its broadcast's look, for one with no graphic of its own for it -
// see LeadInCardSkin.)
const Side = ({
	t,
	right,
	skin,
}: {
	t: LeadInTeam | undefined;
	right: boolean;
	skin: LeadInCardSkin | undefined;
}) => {
	const c = skin ? paintFor("teamMain", skin, t) : mainOf(t);
	const look = lookOf(skin);
	return (
		<div
			style={{
				display: "flex",
				flexDirection: right ? "row-reverse" : "row",
				alignItems: "center",
				gap: "0.6em",
				minWidth: 0,
				padding: "0.45em 0.8em",
				background: skin
					? paintFor(look.team, skin, t)
					: `linear-gradient(${right ? 270 : 90}deg, ${shade(c, -0.35)} 0%, ${c} 18%, ${shade(c, -0.5)} 100%)`,
				borderBottom: skin
					? undefined
					: `0.22em solid ${t?.colors?.[1] ?? EDGE}`,
				color: skin ? paintFor(look.teamInk, skin, t) : inkOn(c),
			}}
		>
			<Logo t={t} size="3.6em" on={c} />
			<div
				style={{
					flex: 1,
					minWidth: 0,
					textAlign: right ? "left" : "right",
				}}
			>
				<div
					style={{
						fontFamily: look.font,
						fontSize: `${2.5 * look.scale}em`,
						lineHeight: 1,
						textTransform: look.caps,
						whiteSpace: "nowrap",
						overflow: "hidden",
						textOverflow: "ellipsis",
					}}
				>
					{t?.rank !== undefined ? (
						<span style={{ fontSize: "0.5em", marginRight: "0.25em" }}>
							{t.rank}
						</span>
					) : null}
					{schoolName(t)}
				</div>
				<div
					style={{
						fontFamily: look.body,
						fontSize: "1.05em",
						lineHeight: 1.1,
						opacity: 0.9,
						whiteSpace: "nowrap",
						fontVariantNumeric: "tabular-nums",
					}}
				>
					{recordLine(t)}
				</div>
			</div>
		</div>
	);
};

const Bar = ({
	children,
	state,
	width,
	left,
}: {
	children: ReactNode;
	state: BarState;
	width: string;
	// Low on the left, not across the middle.
	left?: boolean;
}) => {
	const ref = useRef<HTMLDivElement | null>(null);
	useEffect(() => {
		if (state === "hidden") {
			return;
		}
		ref.current?.animate?.(
			state === "in"
				? [
						{ opacity: 0, transform: "translateY(1.4em)" },
						{ opacity: 1, transform: "translateY(0)" },
					]
				: [
						{ opacity: 1, transform: "translateY(0)" },
						{ opacity: 0, transform: "translateY(1.4em)" },
					],
			{
				duration: state === "in" ? 420 : 300,
				easing: state === "in" ? "cubic-bezier(.2,.8,.2,1)" : "ease-in",
				fill: "both",
			},
		);
	}, [state]);
	return (
		<div
			ref={ref}
			style={{
				position: "absolute",
				left: left ? "4cqw" : "50%",
				// (Clear of the Skip button in the corner under it - see
				// Court3D.tsx.)
				bottom: "calc(3cqw + clamp(24px, 3.8cqw, 34px))",
				width,
				marginLeft: left ? undefined : `calc(${width} / -2)`,
				fontSize: "clamp(7.5px, 1.55cqw, 20px)",
				lineHeight: 1.1,
				color: LIGHT,
				boxShadow: "0 0.5em 1.8em rgba(0,0,0,0.6)",
				visibility: state === "hidden" ? "hidden" : "visible",
			}}
		>
			{children}
		</div>
	);
};

// Where it's played, as the broadcasts write it under the teams: "TD
// Garden - Boston, MA".
const siteLine = (site: LeadInSite | undefined) =>
	[site?.arena, [site?.city, site?.state].filter(Boolean).join(", ")]
		.filter(Boolean)
		.join(" - ");

const Matchup = ({
	info,
	state,
	skin,
}: {
	info: LeadInInfo;
	state: BarState;
	skin: LeadInCardSkin | undefined;
}) => {
	const look = lookOf(skin);
	return (
		<Bar state={state} width="min(94cqw, 46em)">
			{info.title ? (
				<div
					style={{
						background: look.head,
						color: look.headInk,
						textAlign: "center",
						fontFamily: look.font,
						fontSize: "1.15em",
						letterSpacing: "0.08em",
						textTransform: look.caps,
						padding: "0.3em 1em 0.2em",
						whiteSpace: "nowrap",
						overflow: "hidden",
						textOverflow: "ellipsis",
						borderTop: `0.14em solid ${look.edge}`,
					}}
				>
					{info.title}
				</div>
			) : null}
			<div
				style={{
					display: "grid",
					gridTemplateColumns: "1fr auto 1fr",
					background: look.background,
				}}
			>
				<Side t={info.teams[0]} right={false} skin={skin} />
				<div
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						padding: "0 0.8em",
						background: look.head,
						fontFamily: look.font,
						fontSize: "1.5em",
						color: look.headInk,
					}}
				>
					AT
				</div>
				<Side t={info.teams[1]} right skin={skin} />
			</div>
			{siteLine(info.site) ? (
				<div
					style={{
						background: look.head,
						color: look.headInk,
						textAlign: "center",
						fontFamily: look.body,
						fontSize: "1.05em",
						letterSpacing: "0.06em",
						textTransform: look.caps,
						padding: "0.3em 1em 0.25em",
						whiteSpace: "nowrap",
						overflow: "hidden",
						textOverflow: "ellipsis",
					}}
				>
					{siteLine(info.site)}
				</div>
			) : null}
		</Bar>
	);
};

// A SCHOOL'S STARTERS: each man's head over the bar, his number on a tab,
// his name, his class and height.
const Starters = ({
	t,
	men,
	state,
	skin,
}: {
	t: LeadInTeam | undefined;
	men: LeadInStarter[];
	state: BarState;
	skin: LeadInCardSkin | undefined;
}) => {
	const c = skin ? paintFor("teamMain", skin, t) : mainOf(t);
	const look = lookOf(skin);
	return (
		<Bar state={state} width="min(96cqw, 64em)">
			<div
				style={{
					display: "grid",
					gridTemplateColumns: `auto repeat(${Math.max(1, men.length)}, minmax(0, 1fr))`,
					background: look.background,
					color: look.ink,
					borderTop: `0.16em solid ${c}`,
					borderBottom: `0.16em solid ${c}`,
				}}
			>
				<div
					style={{
						display: "flex",
						alignItems: "center",
						gap: "0.5em",
						padding: "0.5em 0.9em",
						background: skin
							? paintFor(look.team, skin, t)
							: `linear-gradient(90deg, ${shade(c, -0.3)}, ${shade(c, -0.62)})`,
						color: skin
							? paintFor(look.teamInk, skin, t)
							: inkOn(shade(c, -0.45)),
					}}
				>
					<Logo t={t} size="3.2em" />
					<div
						style={{
							fontFamily: look.font,
							fontSize: "1.55em",
							lineHeight: 0.98,
							textTransform: look.caps,
							whiteSpace: "nowrap",
						}}
					>
						{schoolName(t)}
						<br />
						Starters
					</div>
				</div>
				{men.map((p, k) => {
					const [first, last] = splitName(p.name);
					const cls = p.cls ? (CLASS_WORDS[p.cls] ?? p.cls) : p.pos;
					return (
						<div
							key={p.pid}
							style={{
								position: "relative",
								minWidth: 0,
								padding: "0.55em 0.4em 0.45em 0.7em",
								borderLeft:
									k > 0 ? "1px solid rgba(255,255,255,0.18)" : undefined,
							}}
						>
							{/* His head, over the bar: his headshot off his 3D man, or
							    (till it is taken, or with a photo) his picture. */}
							<div
								style={{
									position: "absolute",
									bottom: "100%",
									left: "50%",
									width: "5.4em",
									height: "5.4em",
									marginLeft: "-2.7em",
									overflow: "hidden",
									pointerEvents: "none",
								}}
							>
								{p.head ? (
									<img
										src={p.head}
										alt=""
										style={{
											position: "absolute",
											display: "block",
											...pct(headBox(100, 100, BOX_SPAN, BOX_CHIN)),
										}}
									/>
								) : (
									// (His drawn face framed as a headshot: faces.js's
									// crown to chin, 400 of its 400 by 600, as his head's.)
									<div
										style={{
											position: "absolute",
											...pct(faceBox(100, 100, BOX_SPAN, BOX_CHIN)),
										}}
									>
										<PlayerPicture
											face={p.face}
											imgURL={p.imgURL}
											colors={p.colors ?? t?.colors}
											jersey={p.jersey}
											tid={p.tid}
											season={p.season}
										/>
									</div>
								)}
							</div>
							{p.jerseyNumber ? (
								<span
									style={{
										position: "absolute",
										top: "-0.75em",
										left: "0.7em",
										minWidth: "1.9em",
										padding: "0.12em 0.3em",
										textAlign: "center",
										fontFamily: look.font,
										fontSize: "1.05em",
										lineHeight: 1,
										background: look.head,
										color: look.headInk,
										border: `1px solid ${c}`,
										borderRadius: "0.2em",
									}}
								>
									{p.jerseyNumber}
								</span>
							) : null}
							<div
								style={{
									fontFamily: look.font,
									textTransform: look.caps,
									lineHeight: 1,
									whiteSpace: "nowrap",
									overflow: "hidden",
									textOverflow: "ellipsis",
								}}
							>
								<div style={{ fontSize: "1.2em", marginTop: "0.35em" }}>
									{first}
								</div>
								<div style={{ fontSize: "1.55em" }}>{last}</div>
							</div>
							<div
								style={{
									marginTop: "0.3em",
									fontFamily: look.body,
									fontSize: "1.05em",
									color: look.dim,
									textTransform: look.caps,
									whiteSpace: "nowrap",
									overflow: "hidden",
									textOverflow: "ellipsis",
								}}
							>
								{[cls, heightOf(p.hgt)].filter(Boolean).join(" ")}
							</div>
						</div>
					);
				})}
			</div>
		</Bar>
	);
};

// What is up, and what is on its way down.
export type Up = { now?: LeadInGraphic; was?: LeadInGraphic };

// Both sides' lineups (see LeadInBars): up while either side's starters
// are - staying up from one to the other - and going once neither is.
const isStarters = (g: LeadInGraphic | undefined) =>
	g === "starters0" || g === "starters1";
export const lineupsStateOf = (up: Up): BarState =>
	isStarters(up.now) ? "in" : isStarters(up.was) ? "out" : "hidden";

export const LeadIn = ({
	info,
	tickRef,
	upYet,
	matchupUp = false,
	brief = false,
	at = graphicAt,
}: {
	info: LeadInInfo;
	// Told the show's time each frame (see pregameShow's onTick).
	tickRef: RefObject<((t: number) => void) | undefined>;
	// What was up before the arena, and a brief one or not (see leadIn.ts
	// LeadInPace).
	upYet?: LeadInPace["upYet"];
	matchupUp?: boolean;
	brief?: boolean;
	// What is up at its time t: over the 3D court's shots (leadIn.ts
	// graphicAt), or before them (see leadInFront.ts frontGraphic). (`pace`:
	// how its broadcast puts its starters up, see LeadInPace.)
	at?: (t: number, pace: LeadInPace) => LeadInGraphic | undefined;
}) => {
	askFonts();
	const [up, setUp] = useState<Up>({});
	const [call, setCall] = useState<LeadInCall | undefined>(undefined);
	const atRef = useRef(at);
	atRef.current = at;
	const joined = info.bars?.lineups !== undefined;
	const calls = leadInCalls(info.bars);
	const cards = info.cards?.length ?? 0;
	const paceRef = useRef<LeadInPace>({});
	paceRef.current = {
		joined,
		calls,
		cards,
		brief,
		...(upYet ? { upYet } : {}),
		matchupUp,
	};
	// (Wiped to or from a star's card, and how long into it as it came on;
	// the cards coming up.)
	const [wipe, setWipe] = useState<WipeOn | undefined>(undefined);
	const wipeRef = useRef(wipe);
	const wipeSince = useRef(0);
	const [soon, setSoon] = useState(false);
	const callRef = useRef(call);
	callRef.current = call;
	const upRef = useRef(up);
	upRef.current = up;
	useEffect(() => {
		// (Before the arena there are none: see `at`.)
		const own = atRef.current === graphicAt;
		tickRef.current = (t: number) => {
			const now = atRef.current(t, paceRef.current);
			const c = calledAt(t, paceRef.current);
			const was = callRef.current;
			if (c?.side !== was?.side || c?.slot !== was?.slot) {
				callRef.current = c;
				setCall(c);
			}
			const wiped = own ? wipeAt(t, paceRef.current) : undefined;
			if (wiped?.at !== wipeRef.current?.at) {
				wipeRef.current = wiped;
				wipeSince.current = wiped ? t - (wiped.at - WIPE_MS / 2) : 0;
				setWipe(wiped);
			}
			setSoon(own && featSoon(t, paceRef.current));
			const cur = upRef.current;
			if (now !== cur.now) {
				const next = { now, was: cur.now };
				upRef.current = next;
				setUp(next);
			}
		};
		return () => {
			tickRef.current = undefined;
		};
	}, [tickRef]);
	// A network's own bars, if it has them (see LeadInBars): the matchup's
	// with a title row if there's a title to put in it.
	const bars = info.bars;
	const matchupBar = matchupBarOf(bars, !!info.barTitle);
	// Both sides' starters on one graphic, up over both their looks - or
	// each side's on its own.
	const lineupsBar = bars?.lineups;
	const awayBar = lineupsBar
		? undefined
		: (bars?.startersAway ?? bars?.starters);
	const homeBar = lineupsBar
		? undefined
		: (bars?.startersHome ?? bars?.starters);
	const startersBars = [awayBar, homeBar] as const;
	// (The same ones from one drawing to the next: a bar begins again with a
	// new one.)
	const [nameBar, starBar, wipeBar] = useMemo(
		() =>
			[bars?.name, bars?.star, bars?.wipe].map((b) => inTeamColors(b, bars)),
		[bars],
	);
	// (Down and gone.)
	useEffect(() => {
		const was = up.was;
		if (was === undefined) {
			return;
		}
		const own =
			was === "matchup"
				? matchupBar
				: was === "starters0" || was === "starters1"
					? (lineupsBar ?? (was === "starters0" ? awayBar : homeBar))
					: was === "key0" || was === "key1"
						? nameBar
						: undefined;
		const id = setTimeout(
			() => {
				setUp((u) => (u.was === undefined ? u : { now: u.now }));
			},
			own ? leadInBarOutMs(own) + 40 : 320,
		);
		return () => clearTimeout(id);
	}, [up.was, matchupBar, lineupsBar, awayBar, homeBar, nameBar]);

	const stateOf = (g: LeadInGraphic): BarState =>
		up.now === g ? "in" : up.was === g ? "out" : "hidden";
	const lineupsState = lineupsStateOf(up);
	// (Its broadcast's look for the story cards.)
	const cardSkin = cardSkinOf(info.bars);
	// (Their fonts, and the stars' graphics', in before the first goes up.)
	useEffect(() => {
		void addFonts(cardFontsOf(cardSkinOf(info.bars), info.bars));
	}, [info.bars]);
	const cardsUp = [cardOf(up.now), cardOf(up.was)];
	// (A side's star's own graphics: his team as both, he the one man of
	// both.)
	const hisOf = (side: 0 | 1) => {
		const t = info.teams[side];
		const star = info.stars?.[side];
		const men: LeadInStarter[] = star
			? [{ ...star, ...(star.sub ? { cls: star.sub } : {}) }]
			: [];
		return {
			teams: [t, t] as [LeadInTeam | undefined, LeadInTeam | undefined],
			starters: [men, men] as [LeadInStarter[], LeadInStarter[]],
		};
	};
	return (
		<div
			style={{
				position: "absolute",
				inset: 0,
				pointerEvents: "none",
				overflow: "hidden",
				fontFamily: bold,
			}}
		>
			{/* (A network's bar there from the first, out of sight: its fonts
			    in and its words fitted before it goes up.) */}
			{matchupBar ? (
				<LeadInBar
					style={matchupBar}
					teams={info.teams}
					{...(info.barTitle ? { title: info.barTitle } : {})}
					{...(info.site ? { site: info.site } : {})}
					state={stateOf("matchup")}
				/>
			) : stateOf("matchup") !== "hidden" ? (
				<Matchup info={info} state={stateOf("matchup")} skin={cardSkin} />
			) : null}
			{([0, 1] as const).map((side) => {
				const star = info.stars?.[side];
				const st = stateOf(side === 0 ? "key0" : "key1");
				return star && nameBar ? (
					<LeadInBar
						key={`n${side}`}
						style={nameBar}
						{...hisOf(side)}
						state={st}
					/>
				) : star && st !== "hidden" ? (
					<LeadInName
						key={`n${side}`}
						star={star}
						t={info.teams[side]}
						skin={cardSkin}
						state={st}
					/>
				) : null;
			})}
			{/* (A star's card there from his close-up on, out of sight: his
			    picture in and drawn before it is cut to. Gone with the cut.) */}
			{([0, 1] as const).map((side) => {
				const star = info.stars?.[side];
				const near = soon || up.now === "feat0" || up.now === "feat1";
				return star && near && starBar ? (
					<LeadInBar
						key={`f${side}`}
						style={starBar}
						{...hisOf(side)}
						state={
							up.now === (side === 0 ? "feat0" : "feat1") ? "in" : "hidden"
						}
						full
					/>
				) : star && near ? (
					<LeadInFeature
						key={`f${side}`}
						star={star}
						t={info.teams[side]}
						side={side}
						skin={cardSkin}
						on={up.now === (side === 0 ? "feat0" : "feat1")}
					/>
				) : null;
			})}
			{info.cards?.map((card, k) =>
				cardsUp.includes(k) ? (
					<LeadInStoryCard
						key={`c${k}`}
						card={card}
						teams={info.teams}
						skin={cardSkin}
						{...(info.bars ? { bars: info.bars } : {})}
						college={info.level === "college"}
						state={cardsUp[0] === k ? "in" : "out"}
					/>
				) : null,
			)}
			{/* (The starters there from the first, out of sight: their faces
			    drawn by the time the bar goes up.) */}
			{lineupsBar ? (
				<LeadInBar
					style={lineupsBar}
					teams={info.teams}
					starters={info.starters}
					called={
						call === undefined
							? undefined
							: call.side === 0
								? [call.slot, undefined]
								: [undefined, call.slot]
					}
					state={lineupsState}
				/>
			) : null}
			{([0, 1] as const).map((side) => {
				if (lineupsBar) {
					return null;
				}
				const t = info.teams[side];
				const st = stateOf(side === 0 ? "starters0" : "starters1");
				const startersBar = startersBars[side];
				// (Its own man called out - in either side's writing, both its.)
				const slot = call?.side === side ? call.slot : undefined;
				return startersBar ? (
					<LeadInBar
						key={`s${side}`}
						style={startersBar}
						teams={[t, t]}
						starters={[info.starters[side], info.starters[side]]}
						called={[slot, slot]}
						state={st}
					/>
				) : (
					<Starters
						key={`s${side}`}
						t={t}
						men={info.starters[side]}
						state={st}
						skin={cardSkin}
					/>
				);
			})}
			{wipe && wipeBar ? (
				<LeadInBar
					key={wipe.at}
					style={wipeBar}
					{...hisOf(wipe.side)}
					state="in"
					full
				/>
			) : wipe ? (
				<LeadInWipe
					key={wipe.at}
					t={info.teams[wipe.side]}
					skin={cardSkin}
					right={wipe.side === 1}
					since={wipeSince.current}
				/>
			) : null}
		</div>
	);
};
