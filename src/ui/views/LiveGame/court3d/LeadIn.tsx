import type { FaceConfig } from "facesjs";
import { useLogoOnColor } from "../../../util/logoOnColor.ts";
import {
	useEffect,
	useRef,
	useState,
	type ReactNode,
	type RefObject,
} from "react";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import { lightness, shade } from "./figure.ts";
import type { LeadInBars } from "../../../../common/types.ts";
import {
	calledAt,
	cardOf,
	graphicAt,
	leadInCalls,
	type LeadInCall,
	type LeadInGraphic,
	type LeadInPace,
} from "./leadIn.ts";
import {
	LeadInBar,
	leadInBarOutMs,
	type BarState,
	type LeadInSite,
} from "./LeadInBar.tsx";
import { LeadInOpen, type OpenInfo } from "./LeadInOpen.tsx";
import { cardFontsOf, cardSkinOf, LeadInStoryCard } from "./LeadInCard.tsx";
import { addFonts } from "./CustomScoreBug.tsx";
import type { LeadInCard as LeadInCardData } from "../../../../common/leadInCards.ts";
import { faceBox, headBox } from "./leadInHeads.ts";

// THE BROADCAST'S LEAD-IN, its graphics (the shots: leadIn.ts): the open
// over black (LeadInOpen.tsx - the game ball, then each team's logo on a
// ball of its colors); the matchup bar under the look over the building;
// each side's key man's line under him, in close; each side's starters
// across the bottom. A college game's and a pro one's. The game's own look,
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
	// The team whose look those are (its jersey picture, see MyFace).
	tid?: number;
};

// A side's key man, in close: his season's line going in.
export type LeadInKey = {
	pid: number;
	name: string;
	jerseyNumber?: string;
	// His class or his position, his height.
	sub?: string;
	// "Season averages", "Playoff averages".
	label: string;
	stats: [string, string][];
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
	keys?: [LeadInKey | undefined, LeadInKey | undefined];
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

const NAVY = "#0d1520";
const PANEL = "rgba(13, 21, 32, 0.94)";
const LIGHT = "#e9edf2";
const DIM = "#9fb0c4";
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

// THE OPEN, faded out as the first look comes on.
const Open = ({
	info,
	leaving,
	tRef,
	flat,
}: {
	info: LeadInInfo;
	leaving: boolean;
	tRef: RefObject<number>;
	flat: boolean;
}) => {
	const ref = useRef<HTMLDivElement | null>(null);
	useEffect(() => {
		if (leaving) {
			ref.current?.animate?.([{ opacity: 1 }, { opacity: 0 }], {
				duration: 450,
				easing: "ease-in",
				fill: "both",
			});
		}
	}, [leaving]);
	const teamOf = (t: LeadInTeam | undefined): OpenInfo["teams"][number] => ({
		name: schoolName(t),
		...(t?.rank !== undefined ? { rank: t.rank } : {}),
		line: recordLine(t),
		color: mainOf(t),
		...(t?.imgURL || t?.imgURLSmall ? { logo: t.imgURL ?? t.imgURLSmall } : {}),
		...(t?.abbrev ? { abbrev: t.abbrev } : {}),
	});
	const open: OpenInfo = {
		title:
			info.level === "college"
				? ["College", "Basketball"]
				: [info.leagueName?.trim() || "Pro", "Basketball"],
		...(info.leagueLogo ? { leagueLogo: info.leagueLogo } : {}),
		teams: [teamOf(info.teams[0]), teamOf(info.teams[1])],
	};
	return (
		<div ref={ref} style={{ position: "absolute", inset: 0 }}>
			<LeadInOpen info={open} tRef={tRef} flat={flat} />
		</div>
	);
};

// THE MATCHUP BAR, low in the picture.
const Side = ({ t, right }: { t: LeadInTeam | undefined; right: boolean }) => {
	const c = mainOf(t);
	return (
		<div
			style={{
				display: "flex",
				flexDirection: right ? "row-reverse" : "row",
				alignItems: "center",
				gap: "0.6em",
				minWidth: 0,
				padding: "0.45em 0.8em",
				background: `linear-gradient(${right ? 270 : 90}deg, ${shade(c, -0.35)} 0%, ${c} 18%, ${shade(c, -0.5)} 100%)`,
				borderBottom: `0.22em solid ${t?.colors?.[1] ?? EDGE}`,
				color: inkOn(c),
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
						fontFamily: heavy,
						fontSize: "2.5em",
						lineHeight: 1,
						textTransform: "uppercase",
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
						fontFamily: bold,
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

const Matchup = ({ info, state }: { info: LeadInInfo; state: BarState }) => (
	<Bar state={state} width="min(94cqw, 46em)">
		{info.title ? (
			<div
				style={{
					background: NAVY,
					textAlign: "center",
					fontFamily: heavy,
					fontSize: "1.15em",
					letterSpacing: "0.08em",
					textTransform: "uppercase",
					padding: "0.3em 1em 0.2em",
					whiteSpace: "nowrap",
					overflow: "hidden",
					textOverflow: "ellipsis",
					borderTop: `0.14em solid ${EDGE}`,
				}}
			>
				{info.title}
			</div>
		) : null}
		<div
			style={{
				display: "grid",
				gridTemplateColumns: "1fr auto 1fr",
				background: PANEL,
			}}
		>
			<Side t={info.teams[0]} right={false} />
			<div
				style={{
					display: "flex",
					alignItems: "center",
					justifyContent: "center",
					padding: "0 0.8em",
					background: NAVY,
					fontFamily: heavy,
					fontSize: "1.5em",
					color: LIGHT,
				}}
			>
				AT
			</div>
			<Side t={info.teams[1]} right />
		</div>
		{siteLine(info.site) ? (
			<div
				style={{
					background: NAVY,
					textAlign: "center",
					fontFamily: bold,
					fontSize: "1.05em",
					letterSpacing: "0.06em",
					textTransform: "uppercase",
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

// A SCHOOL'S STARTERS: each man's head over the bar, his number on a tab,
// his name, his class and height.
const Starters = ({
	t,
	men,
	state,
}: {
	t: LeadInTeam | undefined;
	men: LeadInStarter[];
	state: BarState;
}) => {
	const c = mainOf(t);
	return (
		<Bar state={state} width="min(96cqw, 64em)">
			<div
				style={{
					display: "grid",
					gridTemplateColumns: `auto repeat(${Math.max(1, men.length)}, minmax(0, 1fr))`,
					background: PANEL,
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
						background: `linear-gradient(90deg, ${shade(c, -0.3)}, ${shade(c, -0.62)})`,
						color: inkOn(shade(c, -0.45)),
					}}
				>
					<Logo t={t} size="3.2em" />
					<div
						style={{
							fontFamily: heavy,
							fontSize: "1.55em",
							lineHeight: 0.98,
							textTransform: "uppercase",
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
										fontFamily: heavy,
										fontSize: "1.05em",
										lineHeight: 1,
										background: NAVY,
										border: `1px solid ${c}`,
										borderRadius: "0.2em",
									}}
								>
									{p.jerseyNumber}
								</span>
							) : null}
							<div
								style={{
									fontFamily: heavy,
									textTransform: "uppercase",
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
									fontFamily: bold,
									fontSize: "1.05em",
									color: DIM,
									textTransform: "uppercase",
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

// A SIDE'S KEY MAN, in close: low on the left, his team's color, his
// number, his name, and his line going in - each figure on its own.
const Key = ({
	t,
	k,
	state,
}: {
	t: LeadInTeam | undefined;
	k: LeadInKey;
	state: BarState;
}) => {
	const c = mainOf(t);
	const [first, last] = splitName(k.name);
	return (
		<Bar state={state} width="min(92cqw, 40em)" left>
			<div
				style={{ display: "flex", alignItems: "stretch", background: PANEL }}
			>
				<div
					style={{
						display: "flex",
						alignItems: "center",
						justifyContent: "center",
						flex: "none",
						width: "4.6em",
						background: `linear-gradient(180deg, ${c}, ${shade(c, -0.45)})`,
						color: inkOn(c),
					}}
				>
					<Logo t={t} size="3.6em" />
				</div>
				<div
					style={{
						flex: "1 1 auto",
						minWidth: 0,
						padding: "0.45em 0.9em 0.4em",
						borderTop: `0.16em solid ${c}`,
					}}
				>
					<div
						style={{
							display: "flex",
							alignItems: "baseline",
							gap: "0.45em",
							whiteSpace: "nowrap",
							overflow: "hidden",
						}}
					>
						{k.jerseyNumber ? (
							<span
								style={{
									fontFamily: heavy,
									fontSize: "1.5em",
									color: DIM,
								}}
							>
								{k.jerseyNumber}
							</span>
						) : null}
						<span
							style={{
								fontFamily: heavy,
								fontSize: "2.1em",
								lineHeight: 1,
								textTransform: "uppercase",
								overflow: "hidden",
								textOverflow: "ellipsis",
							}}
						>
							{first ? (
								<span style={{ fontSize: "0.62em", marginRight: "0.25em" }}>
									{first}
								</span>
							) : null}
							{last}
						</span>
						{k.sub ? (
							<span
								style={{
									fontFamily: bold,
									fontSize: "1em",
									color: DIM,
									textTransform: "uppercase",
								}}
							>
								{k.sub}
							</span>
						) : null}
					</div>
					<div
						style={{
							display: "flex",
							alignItems: "baseline",
							gap: "1.1em",
							marginTop: "0.2em",
							whiteSpace: "nowrap",
						}}
					>
						<span
							style={{
								fontFamily: bold,
								fontSize: "0.9em",
								letterSpacing: "0.08em",
								color: DIM,
								textTransform: "uppercase",
							}}
						>
							{k.label}
						</span>
						{k.stats.map(([v, what]) => (
							<span key={what} style={{ fontVariantNumeric: "tabular-nums" }}>
								<span style={{ fontFamily: heavy, fontSize: "1.55em" }}>
									{v}
								</span>
								<span
									style={{
										fontFamily: bold,
										fontSize: "0.95em",
										marginLeft: "0.2em",
										color: DIM,
									}}
								>
									{what}
								</span>
							</span>
						))}
					</div>
				</div>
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
	at = graphicAt,
	callAt = calledAt,
	opens = true,
	flat = false,
}: {
	info: LeadInInfo;
	// Told the show's time each frame (see pregameShow's onTick).
	tickRef: RefObject<((t: number) => void) | undefined>;
	// What is up at its time t: over the 3D court's shots (leadIn.ts
	// graphicAt), or with no picture under it (waitGraphicAt) - and who is
	// being called out then (calledAt, waitCalledAt). (`pace`: how its
	// broadcast puts its starters up, see LeadInPace.)
	at?: (t: number, pace: LeadInPace) => LeadInGraphic | undefined;
	callAt?: (t: number, pace: LeadInPace) => LeadInCall | undefined;
	// Begun from its open - or not, its graphics seen already (see
	// pregameShow.ts SEEN_FROM).
	opens?: boolean;
	// Its open drawn on the page alone, nothing on a graphics card (see
	// LeadInOpen.tsx).
	flat?: boolean;
}) => {
	askFonts();
	const [up, setUp] = useState<Up>(() => (opens ? { now: "open" } : {}));
	const [call, setCall] = useState<LeadInCall | undefined>(undefined);
	const atRef = useRef(at);
	atRef.current = at;
	const callAtRef = useRef(callAt);
	callAtRef.current = callAt;
	const paceRef = useRef<LeadInPace>({});
	const joined = info.bars?.lineups !== undefined;
	const calls = leadInCalls(info.bars);
	const cards = info.cards?.length ?? 0;
	if (
		paceRef.current.joined !== joined ||
		paceRef.current.calls !== calls ||
		paceRef.current.cards !== cards
	) {
		paceRef.current = { joined, calls, cards };
	}
	const callRef = useRef(call);
	callRef.current = call;
	const upRef = useRef(up);
	upRef.current = up;
	// (The lead-in's time, for the open's own frames.)
	const tRef = useRef(0);
	useEffect(() => {
		tickRef.current = (t: number) => {
			tRef.current = t;
			const now = atRef.current(t, paceRef.current);
			const c = callAtRef.current(t, paceRef.current);
			const was = callRef.current;
			if (c?.side !== was?.side || c?.slot !== was?.slot) {
				callRef.current = c;
				setCall(c);
			}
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
	const matchupBar =
		info.barTitle && bars?.matchupTitled
			? bars.matchupTitled
			: (bars?.matchup ?? bars?.matchupTitled);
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
					: undefined;
		const id = setTimeout(
			() => {
				setUp((u) => (u.was === undefined ? u : { now: u.now }));
			},
			was === "open" ? 480 : own ? leadInBarOutMs(own) + 40 : 320,
		);
		return () => clearTimeout(id);
	}, [up.was, matchupBar, lineupsBar, awayBar, homeBar]);

	const stateOf = (g: LeadInGraphic): BarState =>
		up.now === g ? "in" : up.was === g ? "out" : "hidden";
	const lineupsState = lineupsStateOf(up);
	// (Its broadcast's look for the story cards.)
	const cardSkin = cardSkinOf(info.bars);
	// (Their fonts in before the first goes up.)
	useEffect(() => {
		if (info.cards?.length) {
			void addFonts(cardFontsOf(cardSkinOf(info.bars), info.bars));
		}
	}, [info.bars, info.cards?.length]);
	const cardsUp = [cardOf(up.now), cardOf(up.was)];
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
			{up.now === "open" || up.was === "open" ? (
				<Open info={info} leaving={up.now !== "open"} tRef={tRef} flat={flat} />
			) : null}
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
				<Matchup info={info} state={stateOf("matchup")} />
			) : null}
			{([0, 1] as const).map((side) => {
				const k = info.keys?.[side];
				const st = stateOf(side === 0 ? "key0" : "key1");
				return k && st !== "hidden" ? (
					<Key key={side} t={info.teams[side]} k={k} state={st} />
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
			    drawn under the open, not as the bar goes up.) */}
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
					/>
				);
			})}
		</div>
	);
};
