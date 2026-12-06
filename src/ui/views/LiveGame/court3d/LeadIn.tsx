import type { FaceConfig } from "facesjs";
import {
	useEffect,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
	type RefObject,
} from "react";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import { lightness, shade } from "./figure.ts";
import { graphicAt, type LeadInGraphic } from "./leadIn.ts";

// THE COLLEGE BROADCAST'S LEAD-IN, its graphics (the shots: leadIn.ts): the
// open over black - the title on a ball, then the two schools' logos on
// balls of their colors, each with its rank; the matchup bar under the look
// over the building; each school's starters across the bottom. The game's
// own look, nothing of a real network's (a network's own comes with the
// league's file).

export type LeadInTeam = {
	abbrev?: string;
	region?: string;
	name?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	rank?: number;
	record?: string;
	conf?: string;
};

export type LeadInStarter = {
	pid: number;
	name: string;
	jerseyNumber?: string;
	// "FR" to "5TH".
	cls?: string;
	// Inches.
	hgt?: number;
	face?: FaceConfig;
	imgURL?: string;
	colors?: [string, string, string];
	jersey?: string;
};

export type LeadInInfo = {
	// Road first.
	teams: [LeadInTeam | undefined, LeadInTeam | undefined];
	// Over the matchup bar: the game's conference, event or round.
	title: string;
	starters: [LeadInStarter[], LeadInStarter[]];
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
const askFonts = () => {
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

const Logo = ({ t, size }: { t: LeadInTeam | undefined; size: string }) => {
	const src = t?.imgURL ?? t?.imgURLSmall;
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

// A basketball, drawn: the open's and the bar's mark.
const Ball = ({ size, style }: { size: string; style?: CSSProperties }) => (
	<svg
		viewBox="0 0 100 100"
		style={{ width: size, height: size, flex: "none", ...style }}
		aria-hidden
	>
		<defs>
			<radialGradient id="leadin-ball" cx="38%" cy="32%" r="75%">
				<stop offset="0%" stopColor="#ffb36b" />
				<stop offset="55%" stopColor="#e2661a" />
				<stop offset="100%" stopColor="#7a2c06" />
			</radialGradient>
		</defs>
		<circle cx="50" cy="50" r="48" fill="url(#leadin-ball)" />
		<g fill="none" stroke="#2a1205" strokeWidth="2.6" strokeLinecap="round">
			<path d="M50 2v96M2 50h96" />
			<path d="M16 16Q40 50 16 84M84 16Q60 50 84 84" />
		</g>
	</svg>
);

// THE OPEN.
const KEYFRAMES = `
@keyframes leadin-in { from { opacity: 0 } to { opacity: 1 } }
@keyframes leadin-sweep { from { transform: translateX(-60%) skewX(-24deg) } to { transform: translateX(160%) skewX(-24deg) } }
@keyframes leadin-ball { 0% { transform: scale(0.2) rotate(-200deg); opacity: 0 } 60% { transform: scale(1.06) rotate(8deg); opacity: 1 } 100% { transform: scale(1) rotate(0deg); opacity: 1 } }
@keyframes leadin-up { 0% { transform: translateY(0) scale(1) } 100% { transform: translateY(-5.4em) scale(0.6) } }
@keyframes leadin-word { 0% { transform: scale(1.5); opacity: 0; letter-spacing: 0.3em } 100% { transform: scale(1); opacity: 1; letter-spacing: 0.04em } }
@keyframes leadin-from-left { 0% { transform: translateX(-60cqw) rotate(-260deg) } 80% { transform: translateX(0.4em) rotate(6deg) } 100% { transform: translateX(0) rotate(0deg) } }
@keyframes leadin-from-right { 0% { transform: translateX(60cqw) rotate(260deg) } 80% { transform: translateX(-0.4em) rotate(-6deg) } 100% { transform: translateX(0) rotate(0deg) } }
@keyframes leadin-ring { from { transform: scale(0.6); opacity: 0.9 } to { transform: scale(1.9); opacity: 0 } }
`;

const anim = (
	name: string,
	ms: number,
	delay: number,
	easing = "cubic-bezier(.2,.8,.2,1)",
): CSSProperties => ({
	animation: `${name} ${ms}ms ${easing} ${delay}ms both`,
});

// A school's logo on a ball of its colors, its rank by it.
const TeamBall = ({
	t,
	right,
}: {
	t: LeadInTeam | undefined;
	right: boolean;
}) => {
	const c = mainOf(t);
	return (
		<div
			style={{
				position: "relative",
				...anim(right ? "leadin-from-right" : "leadin-from-left", 900, 2300),
			}}
		>
			<div
				style={{
					width: "8.4em",
					height: "8.4em",
					borderRadius: "50%",
					display: "flex",
					alignItems: "center",
					justifyContent: "center",
					background: `radial-gradient(circle at 36% 30%, ${shade(c, 0.32)} 0%, ${c} 46%, ${shade(c, -0.55)} 100%)`,
					boxShadow: `0 0 0 0.16em ${shade(c, -0.6)}, 0 0.8em 2.4em rgba(0,0,0,0.7)`,
				}}
			>
				<Logo t={t} size="5.2em" />
			</div>
			{t?.rank !== undefined ? (
				<span
					style={{
						position: "absolute",
						top: "0.3em",
						[right ? "right" : "left"]: "-0.2em",
						fontFamily: heavy,
						fontSize: "1.7em",
						color: LIGHT,
						textShadow: "0 0.05em 0.3em rgba(0,0,0,0.8)",
					}}
				>
					{t.rank}
				</span>
			) : null}
		</div>
	);
};

const Open = ({ info, leaving }: { info: LeadInInfo; leaving: boolean }) => {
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
	return (
		<div
			ref={ref}
			style={{
				position: "absolute",
				inset: 0,
				overflow: "hidden",
				display: "flex",
				alignItems: "center",
				justifyContent: "center",
				background: `radial-gradient(ellipse at 50% 42%, #1b2a40 0%, ${NAVY} 55%, #04070b 100%)`,
				fontSize: "clamp(7px, 1.55cqw, 17px)",
			}}
		>
			{/* Light sweeping across. */}
			<div
				style={{
					position: "absolute",
					top: "-20%",
					bottom: "-20%",
					left: 0,
					width: "38%",
					background:
						"linear-gradient(90deg, transparent, rgba(243,122,31,0.16), rgba(255,255,255,0.1), transparent)",
					...anim("leadin-sweep", 2600, 200, "ease-in-out"),
				}}
			/>
			<div
				style={{
					position: "absolute",
					left: "50%",
					top: "50%",
					width: "18em",
					height: "18em",
					margin: "-9em 0 0 -9em",
					borderRadius: "50%",
					border: `0.22em solid ${EDGE}`,
					...anim("leadin-ring", 1400, 500, "ease-out"),
				}}
			/>
			<div
				style={{
					position: "relative",
					display: "flex",
					flexDirection: "column",
					alignItems: "center",
					...anim("leadin-up", 600, 2100, "cubic-bezier(.5,0,.2,1)"),
				}}
			>
				<Ball size="7em" style={anim("leadin-ball", 900, 150)} />
				<div
					style={{
						marginTop: "0.45em",
						fontFamily: heavy,
						fontSize: "3em",
						lineHeight: 1,
						color: LIGHT,
						textTransform: "uppercase",
						whiteSpace: "nowrap",
						textShadow: "0 0.06em 0.4em rgba(0,0,0,0.7)",
						...anim("leadin-word", 600, 850),
					}}
				>
					College Basketball
				</div>
			</div>
			<div
				style={{
					position: "absolute",
					left: 0,
					right: 0,
					top: "50%",
					transform: "translateY(-0.4em)",
					display: "flex",
					alignItems: "center",
					justifyContent: "center",
					gap: "2.2em",
				}}
			>
				<TeamBall t={info.teams[0]} right={false} />
				<span
					style={{
						fontFamily: heavy,
						fontSize: "2em",
						color: EDGE,
						...anim("leadin-in", 400, 2900),
					}}
				>
					AT
				</span>
				<TeamBall t={info.teams[1]} right />
			</div>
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
			<Logo t={t} size="3.6em" />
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
					{[t?.record, t?.conf ? `(${t.conf})` : undefined]
						.filter(Boolean)
						.join(" ")}
				</div>
			</div>
		</div>
	);
};

type BarState = "in" | "out" | "hidden";
const Bar = ({
	children,
	state,
	width,
}: {
	children: ReactNode;
	state: BarState;
	width: string;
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
				left: "50%",
				bottom: "4cqw",
				width,
				marginLeft: `calc(${width} / -2)`,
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

const Matchup = ({ info, state }: { info: LeadInInfo; state: BarState }) => (
	<Bar state={state} width="min(94cqw, 46em)">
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
				}}
			>
				<Ball size="2.6em" />
			</div>
			<Side t={info.teams[1]} right />
		</div>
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
					const cls = p.cls ? (CLASS_WORDS[p.cls] ?? p.cls) : undefined;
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
							{/* His head, over the bar. */}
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
								<div style={{ width: "5.4em", height: "8.1em" }}>
									<PlayerPicture
										face={p.face}
										imgURL={p.imgURL}
										colors={p.colors ?? t?.colors}
										jersey={p.jersey}
									/>
								</div>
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

// What is up, and what is on its way down.
type Up = { now?: LeadInGraphic; was?: LeadInGraphic };

export const LeadIn = ({
	info,
	tickRef,
}: {
	info: LeadInInfo;
	// Told the show's time each frame (see pregameShow's onTick).
	tickRef: RefObject<((t: number) => void) | undefined>;
}) => {
	askFonts();
	const [up, setUp] = useState<Up>({ now: "open" });
	const upRef = useRef(up);
	upRef.current = up;
	useEffect(() => {
		tickRef.current = (t: number) => {
			const now = graphicAt(t);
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
	// (Down and gone.)
	useEffect(() => {
		if (up.was === undefined) {
			return;
		}
		const id = setTimeout(
			() => {
				setUp((u) => (u.was === undefined ? u : { now: u.now }));
			},
			up.was === "open" ? 480 : 320,
		);
		return () => clearTimeout(id);
	}, [up.was]);

	const stateOf = (g: LeadInGraphic): BarState =>
		up.now === g ? "in" : up.was === g ? "out" : "hidden";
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
			<style>{KEYFRAMES}</style>
			{up.now === "open" || up.was === "open" ? (
				<Open info={info} leaving={up.now !== "open"} />
			) : null}
			{stateOf("matchup") !== "hidden" ? (
				<Matchup info={info} state={stateOf("matchup")} />
			) : null}
			{/* (The starters there from the first, out of sight: their faces
			    drawn under the open, not as the bar goes up.) */}
			<Starters
				t={info.teams[0]}
				men={info.starters[0]}
				state={stateOf("starters0")}
			/>
			<Starters
				t={info.teams[1]}
				men={info.starters[1]}
				state={stateOf("starters1")}
			/>
		</div>
	);
};
