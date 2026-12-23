import { useEffect, useRef, useState, type CSSProperties } from "react";
import type {
	LeadInCard as Card,
	CardLine,
	CardRow,
} from "../../../../common/leadInCards.ts";
import type { LeadInBars, LeadInCardSkin } from "../../../../common/types.ts";
import { addFonts, family } from "./CustomScoreBug.tsx";
import { lightness } from "./figure.ts";
import type { LeadInTeam } from "./LeadIn.tsx";
import type { BarState } from "./LeadInBar.tsx";

// A STORY CARD of the lead-in (see common/leadInCards.ts) in its broadcast's
// look (LeadInCardSkin): a title band, the two sides' names in their colors,
// and under them either the two side by side a row at a time - each figure,
// the one ahead lit, a bar sharing it out - or each side's own list. Words
// and boxes on the page only (no pictures but the two logos the lead-in has
// already), moved on the compositor.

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

const Logo = ({ t, size }: { t: LeadInTeam | undefined; size: string }) => {
	const src = t?.imgURL ?? t?.imgURLSmall;
	return src ? (
		<img
			src={src}
			alt=""
			style={{
				width: size,
				height: size,
				objectFit: "contain",
				flex: "none",
				filter: "drop-shadow(0 0.06em 0.16em rgba(0,0,0,0.45))",
			}}
		/>
	) : null;
};

const sideName = (t: LeadInTeam | undefined, college: boolean) =>
	(college ? t?.region || t?.name : t?.name || t?.region) ?? t?.abbrev ?? "";

export const LeadInStoryCard = ({
	card,
	teams,
	skin: own,
	bars,
	college,
	state,
}: {
	card: Card;
	teams: [LeadInTeam | undefined, LeadInTeam | undefined];
	skin: LeadInCardSkin | undefined;
	bars?: LeadInBars;
	college: boolean;
	state: BarState;
}) => {
	const skin = { ...BUILT_IN_SKIN, ...own };
	// (Its fonts in before it goes up: there from the first, out of sight.)
	const [, setFontsIn] = useState(0);
	const fonts = cardFontsOf(own, bars);
	const fontKey = fonts.map((f) => f.name).join("|");
	useEffect(() => {
		let live = true;
		void addFonts(fonts).then(() => {
			if (live) {
				setFontsIn((n) => n + 1);
			}
		});
		return () => {
			live = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [fontKey]);

	const ref = useRef<HTMLDivElement | null>(null);
	useEffect(() => {
		if (state === "hidden") {
			return;
		}
		ref.current?.animate?.(
			state === "in"
				? [
						{ opacity: 0, transform: "translateY(1.2em) scale(0.985)" },
						{ opacity: 1, transform: "translateY(0) scale(1)" },
					]
				: [
						{ opacity: 1, transform: "translateY(0)" },
						{ opacity: 0, transform: "translateY(1.2em)" },
					],
			{
				duration: state === "in" ? 450 : 300,
				easing: state === "in" ? "cubic-bezier(.2,.8,.2,1)" : "ease-in",
				fill: "both",
			},
		);
	}, [state]);

	const paint = (c: string, side: 0 | 1) => paintFor(c, own, teams[side]);

	const heading = family(skin.font);
	// (A heading's size, as its font needs it.)
	const hs = (em: number) => `${em * skin.fontScale}em`;
	const body = family(skin.bodyFont);
	const caps: CSSProperties = {
		textTransform: skin.upper ? "uppercase" : undefined,
		fontStyle: skin.italic ? "italic" : undefined,
	};
	const oneLine: CSSProperties = {
		whiteSpace: "nowrap",
		overflow: "hidden",
		textOverflow: "ellipsis",
		minWidth: 0,
	};

	const team = (side: 0 | 1) => {
		const t = teams[side];
		const right = side === 1;
		return (
			<div
				style={{
					display: "flex",
					flexDirection: right ? "row-reverse" : "row",
					alignItems: "center",
					gap: "0.5em",
					padding: "0.3em 0.7em",
					background: paint(skin.team, side),
					color: paint(skin.teamInk, side),
					minWidth: 0,
				}}
			>
				<Logo t={t} size="2em" />
				<div style={{ minWidth: 0, textAlign: right ? "right" : "left" }}>
					<div
						style={{
							...oneLine,
							...caps,
							fontFamily: heading,
							fontSize: hs(1.55),
							lineHeight: 1,
						}}
					>
						{sideName(t, college)}
					</div>
					{card.heads?.[side] ? (
						<div
							style={{
								...oneLine,
								fontFamily: body,
								fontSize: "0.85em",
								opacity: 0.85,
								marginTop: "0.15em",
							}}
						>
							{card.heads[side]}
						</div>
					) : t?.record ? (
						<div
							style={{
								fontFamily: body,
								fontSize: "0.85em",
								opacity: 0.85,
								marginTop: "0.15em",
								fontVariantNumeric: "tabular-nums",
							}}
						>
							{t.record}
						</div>
					) : null}
				</div>
			</div>
		);
	};

	const figure = (row: CardRow, side: 0 | 1) => {
		const ahead = row.edge === side;
		const note = row.note?.[side];
		const right = side === 1;
		return (
			<div
				style={{
					display: "flex",
					flexDirection: right ? "row-reverse" : "row",
					alignItems: "baseline",
					justifyContent: "flex-start",
					gap: "0.35em",
					padding: "0 0.7em",
					minWidth: 0,
				}}
			>
				<span
					style={{
						fontFamily: heading,
						fontSize: hs(1.35),
						lineHeight: 1.05,
						fontVariantNumeric: "tabular-nums",
						padding: "0.02em 0.3em",
						borderRadius: "0.18em",
						background: ahead ? paint(skin.lead, side) : undefined,
						color: ahead ? paint(skin.leadInk, side) : undefined,
					}}
				>
					{row.v[side]}
				</span>
				{note ? (
					<span
						style={{
							fontFamily: body,
							fontSize: "0.8em",
							color: skin.dim,
							...oneLine,
						}}
					>
						{note}
					</span>
				) : null}
			</div>
		);
	};

	const compare = (rows: CardRow[]) => (
		<div>
			{rows.map((row, k) => (
				<div
					key={row.label}
					style={{
						borderTop: k > 0 ? `1px solid ${skin.rule}` : undefined,
						padding: "0.2em 0 0.18em",
					}}
				>
					<div
						style={{
							display: "grid",
							gridTemplateColumns: "1fr 6.5em 1fr",
							alignItems: "center",
						}}
					>
						{figure(row, 0)}
						<div
							style={{
								...caps,
								...oneLine,
								fontStyle: undefined,
								textAlign: "center",
								fontFamily: body,
								fontSize: "0.95em",
								letterSpacing: "0.05em",
								color: skin.labelInk,
								background: skin.label,
								padding: "0.1em 0",
							}}
						>
							{row.label}
						</div>
						{figure(row, 1)}
					</div>
					{row.share ? (
						<div
							style={{
								display: "flex",
								height: "0.2em",
								margin: "0.16em 0.7em 0",
								background: skin.track,
								gap: "0.18em",
							}}
						>
							<div
								style={{
									width: `${row.share[0] * 100}%`,
									background: paint(skin.meter, 0),
									opacity: row.edge === 1 ? 0.55 : 1,
								}}
							/>
							<div
								style={{
									width: `${row.share[1] * 100}%`,
									background: paint(skin.meter, 1),
									opacity: row.edge === 0 ? 0.55 : 1,
								}}
							/>
						</div>
					) : null}
				</div>
			))}
		</div>
	);

	const lineOf = (line: CardLine, side: 0 | 1) => (
		<div
			style={{
				display: "flex",
				alignItems: "center",
				gap: "0.45em",
				padding: "0.22em 0.7em",
				minWidth: 0,
			}}
		>
			{line.mark ? (
				<span
					style={{
						flex: "none",
						width: "1.35em",
						textAlign: "center",
						fontFamily: heading,
						fontSize: hs(0.95),
						borderRadius: "0.18em",
						background: line.mark === "W" ? paint(skin.lead, side) : skin.track,
						color: line.mark === "W" ? paint(skin.leadInk, side) : skin.dim,
					}}
				>
					{line.mark}
				</span>
			) : null}
			<span style={{ flex: "1 1 auto", minWidth: 0 }}>
				<span
					style={{
						...caps,
						...oneLine,
						display: "block",
						fontFamily: heading,
						fontSize: hs(1.15),
					}}
				>
					{line.main}
				</span>
				{line.sub ? (
					<span
						style={{
							...oneLine,
							display: "block",
							fontFamily: body,
							fontSize: "0.8em",
							color: skin.dim,
							marginTop: "0.05em",
						}}
					>
						{line.sub}
					</span>
				) : null}
			</span>
			{line.value ? (
				<span
					style={{
						flex: "none",
						...caps,
						fontFamily: heading,
						fontSize: hs(1.15),
						fontVariantNumeric: "tabular-nums",
					}}
				>
					{line.value}
				</span>
			) : null}
		</div>
	);

	const listsOf = (lists: [CardLine[], CardLine[]], empty?: string) => (
		<div
			style={{
				display: "grid",
				gridTemplateColumns: "minmax(0, 1fr) minmax(0, 1fr)",
			}}
		>
			{([0, 1] as const).map((side) => (
				<div
					key={side}
					style={{
						borderLeft: side === 1 ? `1px solid ${skin.rule}` : undefined,
						padding: "0.15em 0",
						minWidth: 0,
					}}
				>
					{lists[side].length > 0 ? (
						lists[side].map((line, k) => (
							<div
								key={k}
								style={{
									borderTop: k > 0 ? `1px solid ${skin.rule}` : undefined,
								}}
							>
								{lineOf(line, side)}
							</div>
						))
					) : (
						<div
							style={{
								padding: "0.35em 0.7em",
								fontFamily: body,
								color: skin.dim,
							}}
						>
							{empty}
						</div>
					)}
				</div>
			))}
		</div>
	);

	return (
		<div
			ref={ref}
			style={{
				position: "absolute",
				left: "50%",
				// (Clear of the Skip button in the corner under it - see
				// Court3D.tsx.)
				bottom: "calc(3cqw + clamp(24px, 3.8cqw, 34px))",
				width: "min(94cqw, 44em)",
				fontSize: "clamp(8px, 1.6cqw, 19px)",
				lineHeight: 1.15,
				visibility: state === "hidden" ? "hidden" : "visible",
				translate: "-50% 0",
			}}
		>
			<div
				style={{
					position: "relative",
					overflow: "hidden",
					color: skin.ink,
					background: skin.background,
					borderRadius: `${skin.radius}em`,
					border: skin.border,
					boxShadow: skin.shadow,
				}}
			>
				{skin.edge && skin.edge !== "none" ? (
					<div style={{ height: "0.16em", background: skin.edge }} />
				) : null}
				{own?.image ? (
					<div
						style={{
							position: "absolute",
							inset: 0,
							backgroundImage: `url("${own.image.replaceAll('"', "%22")}")`,
							backgroundSize: own.imageSize
								? `auto ${own.imageSize}em`
								: "cover",
							backgroundRepeat: own.imageSize ? "repeat" : "no-repeat",
							backgroundPosition: "center",
							opacity: skin.imageOpacity,
							pointerEvents: "none",
						}}
					/>
				) : null}
				<div style={{ position: "relative" }}>
					<div
						style={{
							display: "flex",
							alignItems: "center",
							gap: "0.6em",
							padding: "0.35em 0.8em 0.3em",
							background: skin.head,
							color: skin.headInk,
						}}
					>
						{own?.mark ? (
							<img
								src={own.mark}
								alt=""
								style={{
									height: "1.6em",
									maxWidth: "5em",
									objectFit: "contain",
									flex: "none",
								}}
							/>
						) : null}
						<span
							style={{
								...caps,
								...oneLine,
								fontFamily: heading,
								fontSize: hs(1.45),
								letterSpacing: `${skin.spacing}em`,
								lineHeight: 1.05,
							}}
						>
							{card.title}
						</span>
						{card.sub ? (
							<span
								style={{
									...oneLine,
									marginLeft: "auto",
									fontFamily: body,
									fontSize: "0.9em",
									opacity: 0.8,
								}}
							>
								{card.sub}
							</span>
						) : null}
					</div>
					<div
						style={{
							display: "grid",
							gridTemplateColumns: "minmax(0, 1fr) minmax(0, 1fr)",
						}}
					>
						{team(0)}
						{team(1)}
					</div>
					{card.shape === "compare"
						? compare(card.rows)
						: listsOf(card.lists, card.empty)}
					{card.foot?.length ? (
						<div
							style={{
								borderTop: `1px solid ${skin.rule}`,
								padding: "0.3em 0.8em 0.35em",
								textAlign: "center",
								fontFamily: body,
								fontSize: "0.9em",
								color: skin.dim,
							}}
						>
							{card.foot.map((f) => (
								<div key={f} style={oneLine}>
									{f}
								</div>
							))}
						</div>
					) : null}
				</div>
			</div>
		</div>
	);
};
