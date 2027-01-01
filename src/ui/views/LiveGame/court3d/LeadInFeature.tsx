import { useEffect, useRef, type CSSProperties } from "react";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import type { LeadInCardSkin } from "../../../../common/types.ts";
import { type Backdrop, useLogoOnColor } from "../../../util/logoOnColor.ts";
import { family } from "./CustomScoreBug.tsx";
import type { LeadInStar, LeadInTeam } from "./LeadIn.tsx";
import type { BarState } from "./LeadInBar.tsx";
import { BUILT_IN_SKIN, crestOn, paintFor } from "./leadInSkin.ts";
import { WIPE_MS } from "./leadInTimes.ts";

// A SIDE'S STAR IN THE LEAD-IN, in his broadcast's look (see
// LeadInCardSkin): his name under him as he warms up; then his own card, all
// over the picture - him, cut out, over his team's color, and what he has
// done going in, a row each - wiped to and from in his team's colors. Moved
// on the compositor, all of it.

const styleOf = (own: LeadInCardSkin | undefined) => {
	const skin = { ...BUILT_IN_SKIN, ...own };
	const caps: CSSProperties = {
		textTransform: skin.upper ? "uppercase" : undefined,
		fontStyle: skin.italic ? "italic" : undefined,
	};
	return {
		skin,
		caps,
		heading: family(skin.font),
		body: family(skin.bodyFont),
		// (A heading's size, as its font needs it.)
		hs: (em: number) => `${em * skin.fontScale}em`,
	};
};
const splitName = (name: string): [string, string] => {
	const n = name.trim();
	const i = n.indexOf(" ");
	return i < 0 ? ["", n] : [n.slice(0, i), n.slice(i + 1)];
};
const ONE_LINE: CSSProperties = {
	whiteSpace: "nowrap",
	overflow: "hidden",
	textOverflow: "ellipsis",
	minWidth: 0,
};
const OUT = "cubic-bezier(.16,.84,.3,1)";

const Crest = ({
	t,
	on,
	style,
}: {
	t: LeadInTeam | undefined;
	// The color under it (see logoOnColor.ts).
	on?: string | Backdrop;
	style: CSSProperties;
}) => {
	const src = useLogoOnColor(t?.imgURL ?? t?.imgURLSmall, on);
	return src ? (
		<img src={src} alt="" style={{ objectFit: "contain", ...style }} />
	) : null;
};

// HIS NAME, low on the left: his team's logo, him - and under him what he
// has done lately, a figure each, and one thing more.
export const LeadInName = ({
	star,
	t,
	skin: own,
	state,
}: {
	star: LeadInStar;
	t: LeadInTeam | undefined;
	skin: LeadInCardSkin | undefined;
	state: BarState;
}) => {
	const { skin, caps, heading, body, hs } = styleOf(own);
	const block = useRef<HTMLDivElement | null>(null);
	const plate = useRef<HTMLDivElement | null>(null);
	// (The logo up first, his name out from behind it - and back.)
	useEffect(() => {
		if (state === "hidden") {
			return;
		}
		const into = state === "in";
		const ms = into ? 380 : 260;
		block.current?.animate?.(
			into
				? [{ transform: "translateY(110%)" }, { transform: "none" }]
				: [{ transform: "none" }, { transform: "translateY(110%)" }],
			{
				duration: ms,
				delay: into ? 0 : 160,
				easing: into ? OUT : "ease-in",
				fill: "both",
			},
		);
		plate.current?.animate?.(
			into
				? [{ transform: "translateX(-102%)" }, { transform: "none" }]
				: [{ transform: "none" }, { transform: "translateX(-102%)" }],
			{
				duration: ms,
				delay: into ? 220 : 0,
				easing: into ? OUT : "ease-in",
				fill: "both",
			},
		);
	}, [state]);
	const [first, last] = splitName(star.name);
	const { lately } = star;
	return (
		<div
			style={{
				position: "absolute",
				left: "5cqw",
				// (Clear of the Skip button in the corner under it - see
				// Court3D.tsx.)
				bottom: "calc(3.4cqw + clamp(24px, 3.8cqw, 34px))",
				maxWidth: "80cqw",
				display: "flex",
				alignItems: "stretch",
				overflow: "hidden",
				fontSize: "clamp(9px, 1.7cqw, 24px)",
				lineHeight: 1.05,
				visibility: state === "hidden" ? "hidden" : "visible",
			}}
		>
			<div
				ref={block}
				style={{
					zIndex: 1,
					flex: "none",
					width: "3.7em",
					display: "flex",
					alignItems: "center",
					justifyContent: "center",
					background: paintFor(skin.team, own, t),
				}}
			>
				<Crest
					t={t}
					on={crestOn(paintFor(skin.team, own, t), skin.background)}
					style={{ width: "2.9em", height: "2.9em" }}
				/>
			</div>
			<div style={{ overflow: "hidden", minWidth: 0 }}>
				<div
					ref={plate}
					style={{
						height: "100%",
						boxSizing: "border-box",
						padding: "0.42em 1.1em 0.4em 0.75em",
						background: skin.background,
						color: skin.ink,
						...caps,
					}}
				>
					<div
						style={{
							display: "flex",
							alignItems: "baseline",
							gap: "0.35em",
							fontFamily: heading,
							fontSize: hs(1.65),
							lineHeight: 1.02,
						}}
					>
						{first ? (
							<span style={{ flex: "none", opacity: 0.85 }}>{first}</span>
						) : null}
						<span style={ONE_LINE}>{last}</span>
						{star.sub && !lately ? (
							<span
								style={{ fontFamily: body, fontSize: "0.6em", color: skin.dim }}
							>
								{star.sub}
							</span>
						) : null}
					</div>
					{lately && lately.figs.length > 0 ? (
						<div
							style={{
								display: "flex",
								alignItems: "baseline",
								gap: "0.9em",
								marginTop: "0.22em",
								fontFamily: body,
								whiteSpace: "nowrap",
							}}
						>
							{lately.label ? (
								<span style={{ color: skin.dim }}>{lately.label}</span>
							) : null}
							{lately.figs.map((g) => (
								<span
									key={g.label}
									style={{ fontVariantNumeric: "tabular-nums" }}
								>
									<span style={{ fontFamily: heading, fontSize: hs(1.3) }}>
										{g.v}
									</span>{" "}
									<span style={{ color: skin.dim }}>{g.label}</span>
								</span>
							))}
						</div>
					) : null}
					{lately?.note ? (
						<div
							style={{
								...ONE_LINE,
								marginTop: "0.18em",
								fontFamily: body,
								color:
									skin.edge && !/^(none|transparent)$/.test(skin.edge)
										? skin.edge
										: skin.dim,
							}}
						>
							{lately.note}
						</div>
					) : null}
				</div>
			</div>
		</div>
	);
};

// HIS CARD. (There before it is on, out of sight, for his picture to be
// in - and `on` all at once: the wipe is over the cut to it.)
export const LeadInFeature = ({
	star,
	t,
	side,
	skin: own,
	on,
}: {
	star: LeadInStar;
	t: LeadInTeam | undefined;
	side: 0 | 1;
	skin: LeadInCardSkin | undefined;
	on: boolean;
}) => {
	const { skin, caps, heading, body, hs } = styleOf(own);
	const root = useRef<HTMLDivElement | null>(null);
	useEffect(() => {
		if (!on) {
			return;
		}
		const from = side === 0 ? -1 : 1;
		for (const el of root.current?.querySelectorAll<HTMLElement>("[data-in]") ??
			[]) {
			const k = Number(el.dataset.in);
			if (k < 0) {
				// (Him, and the logo behind him: drifting all the while.)
				el.animate?.(
					[
						{ transform: `translateX(${from * -k * 5}%)` },
						{ transform: `translateX(${from * -k * -1}%)` },
					],
					{
						duration: 6200,
						easing: "cubic-bezier(.05,.75,.35,1)",
						fill: "both",
					},
				);
			} else {
				el.animate?.(
					[
						{ opacity: 0, transform: `translateX(${-from * 1.6}em)` },
						{ opacity: 1, transform: "none" },
					],
					{
						duration: 460,
						delay: WIPE_MS * 0.28 + k * 90,
						easing: OUT,
						fill: "both",
					},
				);
			}
		}
	}, [on, side]);
	const [first, last] = splitName(star.name);
	const main = paintFor("teamMain", own, t);
	const right = side === 1;
	const his: CSSProperties = right ? { right: "3%" } : { left: "3%" };
	return (
		<div
			ref={root}
			style={{
				position: "absolute",
				inset: 0,
				overflow: "hidden",
				visibility: on ? "visible" : "hidden",
				fontSize: "clamp(7px, 1.72cqw, 26px)",
				lineHeight: 1.05,
				color: skin.ink,
				// (Over the building out of focus: his team's color, deepest
				// behind him.)
				background: `linear-gradient(${right ? 270 : 90}deg, color-mix(in srgb, ${main} 88%, #000) 0%, color-mix(in srgb, color-mix(in srgb, ${main} 62%, #000) 84%, transparent) 46%, color-mix(in srgb, color-mix(in srgb, ${main} 30%, #000) 55%, transparent) 100%)`,
			}}
		>
			<div
				data-in={-2}
				style={{
					position: "absolute",
					top: "-14%",
					height: "128%",
					width: "58%",
					...(right ? { right: "-6%" } : { left: "-6%" }),
				}}
			>
				<Crest
					t={t}
					on={main}
					style={{ width: "100%", height: "100%", opacity: 0.2 }}
				/>
			</div>
			<div
				data-in={-1}
				style={{
					position: "absolute",
					bottom: 0,
					height: "97%",
					width: "42%",
					display: "flex",
					alignItems: "flex-end",
					justifyContent: "center",
					...his,
				}}
			>
				{star.portrait ? (
					<img
						src={star.portrait}
						alt=""
						style={{
							height: "100%",
							filter: "drop-shadow(0 0 1.2em rgba(0,0,0,0.45))",
						}}
					/>
				) : star.head ? (
					<img src={star.head} alt="" style={{ height: "92%" }} />
				) : (
					<div style={{ height: "88%", aspectRatio: "2 / 3" }}>
						<PlayerPicture
							face={star.face}
							imgURL={star.imgURL}
							colors={star.colors ?? t?.colors}
							jersey={star.jersey}
							tid={star.tid}
							season={star.season}
						/>
					</div>
				)}
			</div>
			<div
				style={{
					position: "absolute",
					top: "50%",
					width: "48%",
					transform: "translateY(-50%)",
					...(right ? { left: "4%" } : { right: "4%" }),
				}}
			>
				<div
					data-in={0}
					style={{
						display: "flex",
						alignItems: "center",
						gap: "0.7em",
						padding: "0.5em 0.9em",
						background: paintFor(skin.team, own, t),
						color: paintFor(skin.teamInk, own, t),
						...caps,
					}}
				>
					<div style={{ flex: 1, minWidth: 0 }}>
						<div style={{ ...ONE_LINE, fontFamily: body, fontSize: "1.15em" }}>
							{first}
						</div>
						<div
							style={{
								...ONE_LINE,
								fontFamily: heading,
								fontSize: hs(last.length > 11 ? 2.2 : 2.8),
								lineHeight: 1,
							}}
						>
							{last}
						</div>
					</div>
					<div
						style={{
							flex: "none",
							textAlign: "right",
							fontFamily: heading,
							lineHeight: 1,
						}}
					>
						{star.jerseyNumber ? (
							<div style={{ fontSize: hs(2) }}>{star.jerseyNumber}</div>
						) : null}
						{star.sub ? (
							<div style={{ fontFamily: body, fontSize: "1em", opacity: 0.85 }}>
								{star.sub}
							</div>
						) : null}
					</div>
				</div>
				<div style={{ background: skin.background, borderRadius: undefined }}>
					{star.label ? (
						<div
							data-in={1}
							style={{
								padding: "0.45em 1em 0.4em",
								background: skin.head,
								color: skin.headInk,
								fontFamily: body,
								fontSize: "1.05em",
								letterSpacing: `${skin.spacing}em`,
								...caps,
							}}
						>
							{star.label}
						</div>
					) : null}
					{star.rows.map((row, k) => (
						<div
							key={row.label}
							data-in={2 + k}
							style={{
								display: "flex",
								alignItems: "baseline",
								gap: "0.8em",
								padding: "0.34em 1em 0.3em",
								borderTop: k > 0 ? `1px solid ${skin.rule}` : undefined,
							}}
						>
							<span
								style={{
									...ONE_LINE,
									...caps,
									flex: 1,
									fontFamily: body,
									fontSize: "1.3em",
								}}
							>
								{row.label}
							</span>
							{row.note ? (
								<span
									style={{
										...ONE_LINE,
										flex: "none",
										fontFamily: body,
										fontSize: "1em",
										color: skin.dim,
									}}
								>
									{row.note}
								</span>
							) : null}
							<span
								style={{
									...ONE_LINE,
									flex: "none",
									maxWidth: "11em",
									minWidth: "2.6em",
									textAlign: "right",
									fontFamily: heading,
									fontSize: hs(/^[\d"'.]+$/.test(row.v) ? 2.1 : 1.4),
									lineHeight: 1.05,
									fontVariantNumeric: "tabular-nums",
								}}
							>
								{row.v}
							</span>
						</div>
					))}
				</div>
			</div>
		</div>
	);
};

// THE WIPE (see leadIn.ts wipeAt): his team's colors on the slant across the
// picture, his team's logo on them, all of it covered through the middle of
// it - the cut under that. (`since`: how long into it as it comes on.)
const SLANT = 18;
export const LeadInWipe = ({
	t,
	skin: own,
	right,
	since,
}: {
	t: LeadInTeam | undefined;
	skin: LeadInCardSkin | undefined;
	// Which way it goes: to the right, or to the left.
	right: boolean;
	since: number;
}) => {
	const ref = useRef<HTMLDivElement | null>(null);
	const sinceRef = useRef(since);
	useEffect(() => {
		const way = right ? -1 : 1;
		const at = (x: number) => `translateX(${way * x}%)`;
		const a = ref.current?.animate?.(
			[
				{ transform: at(-112), easing: "cubic-bezier(.3,.1,.5,1)" },
				{ transform: at(-5), offset: 0.36, easing: "linear" },
				{ transform: at(5), offset: 0.64, easing: "cubic-bezier(.5,0,.7,.9)" },
				{ transform: at(112) },
			],
			{ duration: WIPE_MS, fill: "both" },
		);
		if (a) {
			a.currentTime = sinceRef.current;
		}
	}, [right]);
	const main = paintFor("teamMain", own, t);
	const bar = (from: number, to: number, background: string) => (
		<div
			style={{
				position: "absolute",
				top: 0,
				bottom: 0,
				left: `${from}%`,
				width: `${to - from}%`,
				background,
			}}
		/>
	);
	const edge = paintFor("team1", own, t);
	const deep = `color-mix(in srgb, ${main} 45%, #000)`;
	return (
		<div
			ref={ref}
			style={{
				position: "absolute",
				top: 0,
				bottom: 0,
				left: "-40%",
				width: "180%",
				transform: "translateX(-112%)",
				willChange: "transform",
			}}
		>
			<div
				style={{
					position: "absolute",
					inset: 0,
					transform: `skewX(${right ? SLANT : -SLANT}deg)`,
				}}
			>
				{bar(0, 5, edge)}
				{bar(4.9, 12, deep)}
				{bar(
					11.9,
					88.1,
					`linear-gradient(180deg, ${main}, color-mix(in srgb, ${main} 70%, #000))`,
				)}
				{bar(88, 95.1, deep)}
				{bar(95, 100, edge)}
			</div>
			<Crest
				t={t}
				on={main}
				style={{
					position: "absolute",
					left: "38%",
					width: "24%",
					top: "14%",
					height: "72%",
					filter: "drop-shadow(0 0.6cqw 1.4cqw rgba(0,0,0,0.45))",
				}}
			/>
		</div>
	);
};
