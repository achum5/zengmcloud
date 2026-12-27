import { useEffect, useState, type CSSProperties, type ReactNode } from "react";
import type { FaceConfig } from "facesjs";
import {
	cardText,
	cardTextShown,
	inkOn,
	RATING_LABELS,
	STAT_LABELS,
	statValue,
	teamCSS,
	type CardFace,
	type CardPiece,
	type CardSubject,
	type CardTemplate,
} from "../../common/cardTemplate.ts";
import { pictureBox } from "../../common/cardHead.ts";
import { cardShines } from "../../common/cardKinds.ts";
import { PlayerPicture } from "./PlayerPicture.tsx";

// One side of a trading card: a template (common/cardTemplate.ts) filled with
// one player as of one season, drawn `width` px wide. Pieces are placed in the
// template's own units and the whole card is scaled to fit, so a card looks
// the same at any size.

const FALLBACK_FONT = "system-ui, -apple-system, Segoe UI, Roboto, sans-serif";
const family = (f: string | undefined) =>
	f === undefined
		? undefined
		: /["',]/.test(f)
			? f
			: `"${f}", ${FALLBACK_FONT}`;

// The fonts templates bring, added to the page once each.
const fontsAdded = new Map<string, Promise<void>>();
const useTemplateFonts = (fonts: CardTemplate["fonts"]) => {
	const [, setLoaded] = useState(0);
	useEffect(() => {
		if (!fonts || typeof FontFace === "undefined") {
			return;
		}
		let live = true;
		const all: Promise<void>[] = [];
		for (const font of fonts) {
			const key = `${font.name}|${font.src}|${font.weight}|${font.style}`;
			let loading = fontsAdded.get(key);
			if (!loading) {
				const face = new FontFace(
					font.name,
					`url(${JSON.stringify(font.src)})`,
					{
						weight: font.weight ?? "normal",
						style: font.style ?? "normal",
					},
				);
				loading = face.load().then(
					(loaded) => {
						document.fonts.add(loaded);
					},
					() => {},
				);
				fontsAdded.set(key, loading);
			}
			all.push(loading);
		}
		void Promise.all(all).then(() => {
			if (live) {
				setLoaded((n) => n + 1);
			}
		});
		return () => {
			live = false;
		};
	}, [fonts]);
};

type Paint = (css: string | undefined) => string | undefined;

// A shiny version's foil, and each kind of special card's: rendered in
// Blender (tools/cards), each lit from the left, straight on and the right,
// so a tilted card can lean from one to the next.
const FOILS = new Set([
	"silver",
	"blue",
	"green",
	"orange",
	"gold",
	"black",
	"insert",
	"leader",
	"milestone",
	"game",
	"feat",
	"playoffs",
	"farewell",
	"draft",
]);
const FOIL_SIDES = ["l", "c", "r"] as const;
const foilSrc = (id: string, side: string, small: boolean) =>
	`/img/cards/foil/${FOILS.has(id) ? id : "silver"}-${side}${small ? "-s" : ""}.webp`;

// What a face is drawn with, besides the player: its colors, whether it is
// drawn small (the half-size pictures do) and whether it is the one big
// card that tilts.
type Draw = {
	paint: Paint;
	small: boolean;
	live: boolean;
};

const FULL: CSSProperties = {
	position: "absolute",
	left: 0,
	top: 0,
	width: "100%",
	height: "100%",
	display: "block",
	objectFit: "cover",
};

// A picture with a smaller copy: a small card draws the copy; a big one
// shows the copy (a small card usually loaded it already) until the full
// picture has come.
const Picture = ({
	src,
	small,
	useSmall,
	style,
}: {
	src: string | undefined;
	small: string | undefined;
	useSmall: boolean;
	style: CSSProperties;
}) => {
	const [loaded, setLoaded] = useState<string | undefined>();
	if (!small || small === src) {
		return <img alt="" src={src} style={style} />;
	}
	if (useSmall) {
		return <img alt="" src={small} style={style} />;
	}
	const ready = loaded === src;
	return (
		<>
			{ready ? null : <img alt="" src={small} style={style} />}
			<img
				alt=""
				src={src}
				style={ready ? style : { ...style, opacity: 0 }}
				onLoad={() => {
					setLoaded(src);
				}}
			/>
		</>
	);
};

const Foil = ({
	id,
	draw,
	strength = 1,
}: {
	id: string;
	draw: Draw;
	strength?: number;
}) => {
	const [loaded, setLoaded] = useState<string | undefined>();
	if (!draw.live) {
		return (
			<img
				alt=""
				src={foilSrc(id, "c", draw.small)}
				style={{ ...FULL, opacity: strength }}
			/>
		);
	}
	// The big card: the small copy until the straight-on render has come,
	// then the three it leans between.
	const ready = loaded === id;
	return (
		<>
			{ready ? null : (
				<img
					alt=""
					src={foilSrc(id, "c", true)}
					style={{ ...FULL, opacity: strength }}
				/>
			)}
			{FOIL_SIDES.map((side) => (
				<img
					key={side}
					alt=""
					src={foilSrc(id, side, false)}
					style={{
						...FULL,
						opacity: ready
							? `calc(var(--card-foil-${side}, ${side === "c" ? 1 : 0}) * ${strength})`
							: 0,
					}}
					onLoad={
						side === "c"
							? () => {
									setLoaded(id);
								}
							: undefined
					}
				/>
			))}
		</>
	);
};

const pieceBox = (piece: CardPiece, paint: Paint): CSSProperties => ({
	position: "absolute",
	left: piece.x,
	top: piece.y,
	width: piece.w,
	height: piece.h,
	background: paint(piece.background),
	border: paint(piece.border),
	borderRadius: piece.radius,
	opacity: piece.opacity,
	clipPath: piece.clip,
	boxShadow: paint(piece.shadow),
	mixBlendMode: piece.blend as CSSProperties["mixBlendMode"],
	maskImage: paint(piece.mask),
	WebkitMaskImage: paint(piece.mask),
	maskSize: piece.mask ? "100% 100%" : undefined,
	WebkitMaskSize: piece.mask ? "100% 100%" : undefined,
	maskRepeat: piece.mask ? "no-repeat" : undefined,
	WebkitMaskRepeat: piece.mask ? "no-repeat" : undefined,
	filter: piece.filter,
	boxSizing: "border-box",
	transform: piece.rotate ? `rotate(${piece.rotate}deg)` : undefined,
	padding: piece.padding,
	overflow:
		piece.show === "picture" || piece.show === "image" || piece.show === "foil"
			? "hidden"
			: undefined,
});

const lettering = (piece: CardPiece, paint: Paint): CSSProperties => ({
	color: paint(piece.color),
	fontSize: piece.size,
	fontWeight: piece.weight,
	fontFamily: family(piece.font),
	fontStyle: piece.italic ? "italic" : undefined,
	textAlign: piece.align,
	textTransform: piece.upper ? "uppercase" : undefined,
	letterSpacing: piece.spacing,
	lineHeight: piece.lineHeight,
	fontVariantNumeric: "tabular-nums",
});

const TextPiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	const text = cardText(piece.text ?? "", subject);
	const style = lettering(piece, paint);
	// A longer name set smaller to fit.
	if (piece.letters && piece.size && text.length > piece.letters) {
		const fit = piece.letters / text.length;
		style.fontSize = piece.size * fit;
		// (The space between its letters with it, or tight letters run
		// together.)
		if (piece.spacing !== undefined) {
			style.letterSpacing = piece.spacing * fit;
		}
	}
	const justify =
		piece.align === "center"
			? "center"
			: piece.align === "right"
				? "flex-end"
				: "flex-start";
	return (
		<div
			style={{
				...pieceBox(piece, paint),
				...style,
				display: "flex",
				alignItems: "center",
				justifyContent: justify,
				whiteSpace: "pre-line",
			}}
		>
			<span style={{ width: "100%" }}>{text}</span>
		</div>
	);
};

const PicturePiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	// (Where the drawing goes is cardHead's, which also knows where his head
	// can be in it.)
	const box = pictureBox(piece);
	return (
		<div style={pieceBox(piece, paint)}>
			<div
				style={{
					position: "absolute",
					width: box.w,
					height: subject.look.imgURL ? piece.h : box.h,
					left: box.x - piece.x,
					bottom: -(piece.padding ?? 0) + (piece.lift ?? 0),
					display: "flex",
					alignItems: "flex-end",
					justifyContent: "center",
				}}
			>
				<PlayerPicture
					colors={subject.look.colors ?? subject.team.colors}
					face={subject.look.face as FaceConfig | undefined}
					imgURL={subject.look.imgURL}
					jersey={subject.look.jersey}
					season={subject.look.season}
					tid={subject.look.tid}
				/>
			</div>
		</div>
	);
};

const StatsPiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	const columns = piece.columns ?? [
		"season",
		"team",
		"gp",
		"pts",
		"trb",
		"ast",
	];
	const maxRows = piece.rows ?? 5;
	const rows = subject.rows.slice(-maxRows);
	const rule = paint(piece.rule);
	// Every line the same height, sized so the most rows it takes fit.
	const rowHeight = piece.h / (maxRows + 1 + (piece.career ? 1 : 0));
	const cell = (i: number): CSSProperties => ({
		textAlign:
			i < 2 && (columns[i] === "season" || columns[i] === "team")
				? "left"
				: "right",
		padding: "0 0.25em",
		height: rowHeight,
		lineHeight: 1,
		whiteSpace: "nowrap",
		verticalAlign: "middle",
	});
	return (
		<div style={{ ...pieceBox(piece, paint), ...lettering(piece, paint) }}>
			<table style={{ width: "100%", borderCollapse: "collapse" }}>
				<thead>
					<tr
						style={{
							color: paint(piece.labelColor),
							background: paint(piece.labelBackground),
						}}
					>
						{columns.map((key, i) => (
							<th
								key={key}
								style={{
									...cell(i),
									fontWeight: 700,
									borderBottom: rule,
								}}
							>
								{STAT_LABELS[key]}
							</th>
						))}
					</tr>
				</thead>
				<tbody>
					{rows.map((row) => (
						<tr key={row.season}>
							{columns.map((key, i) => (
								<td key={key} style={{ ...cell(i), borderBottom: rule }}>
									{statValue(row, key)}
								</td>
							))}
						</tr>
					))}
					{piece.career && subject.career ? (
						<tr style={{ fontWeight: 700 }}>
							{columns.map((key, i) =>
								key === "season" ? (
									<td key={key} style={cell(i)}>
										Career
									</td>
								) : key === "team" ? (
									<td key={key} style={cell(i)} />
								) : (
									<td key={key} style={cell(i)}>
										{statValue(subject.career!, key)}
									</td>
								),
							)}
						</tr>
					) : null}
				</tbody>
			</table>
		</div>
	);
};

const LinePiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	const columns = piece.columns ?? ["pts", "trb", "ast"];
	const row = subject.rows.find((r) => r.season === subject.season);
	return (
		<div
			style={{
				...pieceBox(piece, paint),
				...lettering(piece, paint),
				display: "grid",
				gridTemplateColumns: `repeat(${columns.length}, 1fr)`,
				alignItems: "center",
			}}
		>
			{columns.map((key) => (
				<div key={key} style={{ textAlign: "center", lineHeight: 1.05 }}>
					<div>{row ? statValue(row, key) : "-"}</div>
					<div
						style={{
							fontSize: "0.4em",
							color: paint(piece.labelColor),
							letterSpacing: "0.12em",
							textTransform: "uppercase",
							marginTop: "0.25em",
						}}
					>
						{STAT_LABELS[key]}
					</div>
				</div>
			))}
		</div>
	);
};

const RatingsPiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	if (subject.ratingsHidden) {
		return null;
	}
	const keys = piece.ratings ?? ["ovr", "pot"];
	const value = (key: string) =>
		key === "ovr"
			? subject.ovr
			: key === "pot"
				? subject.pot
				: (subject.ratings[key] ?? 0);
	const label = paint(piece.labelColor);
	let inner: ReactNode;
	if (piece.style === "bars") {
		inner = (
			<div
				style={{
					display: "grid",
					gridTemplateColumns: "1fr 1fr",
					columnGap: "1.4em",
					rowGap: "0.35em",
				}}
			>
				{keys.map((key) => (
					<div
						key={key}
						style={{
							display: "grid",
							gridTemplateColumns: "2.6em 1fr 1.6em",
							alignItems: "center",
							gap: "0.5em",
						}}
					>
						<span style={{ color: label, textTransform: "uppercase" }}>
							{RATING_LABELS[key]}
						</span>
						<span
							style={{
								height: "0.5em",
								background: paint(piece.labelBackground) ?? "#ddd",
								borderRadius: "0.25em",
								overflow: "hidden",
							}}
						>
							<span
								style={{
									display: "block",
									height: "100%",
									width: `${Math.max(0, Math.min(100, value(key)))}%`,
									background: paint(piece.rule) ?? "currentColor",
								}}
							/>
						</span>
						<span style={{ textAlign: "right", fontWeight: 600 }}>
							{value(key)}
						</span>
					</div>
				))}
			</div>
		);
	} else if (piece.style === "boxes") {
		inner = (
			<div
				style={{
					display: "grid",
					gridTemplateColumns: `repeat(${keys.length}, 1fr)`,
					gap: "0.3em",
					height: "100%",
				}}
			>
				{keys.map((key, i) => {
					// The last box is set off in `rule`, with ink that reads on it.
					const lit = i === keys.length - 1 && piece.rule !== undefined;
					const background = paint(lit ? piece.rule : piece.labelBackground);
					const ink = lit && background ? inkOn(background) : undefined;
					return (
						<div
							key={key}
							style={{
								background,
								color: ink,
								display: "flex",
								flexDirection: "column",
								alignItems: "center",
								justifyContent: "center",
							}}
						>
							<span
								style={{
									fontSize: "0.55em",
									color: ink ?? label,
									opacity: ink ? 0.75 : undefined,
									textTransform: "uppercase",
									letterSpacing: "0.06em",
								}}
							>
								{RATING_LABELS[key]}
							</span>
							<span style={{ fontWeight: 700 }}>{value(key)}</span>
						</div>
					);
				})}
			</div>
		);
	} else {
		inner = (
			<div style={{ display: "flex", gap: "0.9em", alignItems: "baseline" }}>
				{keys.map((key) => (
					<span key={key}>
						<span style={{ color: label, textTransform: "uppercase" }}>
							{RATING_LABELS[key]}
						</span>{" "}
						<b>{value(key)}</b>
					</span>
				))}
			</div>
		);
	}
	return (
		<div style={{ ...pieceBox(piece, paint), ...lettering(piece, paint) }}>
			{inner}
		</div>
	);
};

const FactsPiece = ({
	piece,
	subject,
	paint,
}: {
	piece: CardPiece;
	subject: CardSubject;
	paint: Paint;
}) => {
	const facts = subject.facts.slice(0, piece.max ?? 2);
	if (facts.length === 0) {
		return null;
	}
	return (
		<div style={{ ...pieceBox(piece, paint), ...lettering(piece, paint) }}>
			{facts.map((fact) => (
				<div key={fact}>
					{piece.bullet ? (
						<span style={{ color: paint(piece.labelColor) }}>
							{piece.bullet}{" "}
						</span>
					) : null}
					{fact}
				</div>
			))}
		</div>
	);
};

const Piece = ({
	piece,
	subject,
	draw,
}: {
	piece: CardPiece;
	subject: CardSubject;
	draw: Draw;
}) => {
	const { paint } = draw;
	switch (piece.show) {
		case "box":
			return <div style={pieceBox(piece, paint)} />;
		case "text":
			return cardTextShown(piece.text ?? "", subject) ? (
				<TextPiece piece={piece} subject={subject} paint={paint} />
			) : null;
		case "picture":
			return <PicturePiece piece={piece} subject={subject} paint={paint} />;
		case "image":
			return piece.tile ? (
				<div
					style={{
						...pieceBox(piece, paint),
						backgroundImage: `url(${JSON.stringify(
							draw.small && piece.small ? piece.small : (piece.src ?? ""),
						)})`,
						backgroundSize: `${piece.tile}px ${piece.tile}px`,
					}}
				/>
			) : (
				<div style={pieceBox(piece, paint)}>
					<Picture
						src={piece.src}
						small={piece.small}
						useSmall={draw.small}
						style={{ ...FULL, objectFit: piece.fit ?? "cover" }}
					/>
				</div>
			);
		case "foil":
			return subject.tier && cardShines(subject.tier.id) ? (
				<div style={pieceBox(piece, paint)}>
					<Foil id={subject.tier.id} draw={draw} />
				</div>
			) : null;
		case "stats":
			return <StatsPiece piece={piece} subject={subject} paint={paint} />;
		case "line":
			return <LinePiece piece={piece} subject={subject} paint={paint} />;
		case "ratings":
			return <RatingsPiece piece={piece} subject={subject} paint={paint} />;
		case "facts":
			return <FactsPiece piece={piece} subject={subject} paint={paint} />;
	}
};

// Small cards take the half-size pictures (400 wide).
const SMALL_PX = 480;

export const TradingCardFace = ({
	template,
	subject,
	side = "front",
	width,
	live = false,
}: {
	template: CardTemplate;
	subject: CardSubject;
	side?: "front" | "back";
	width: number;
	// The one big card: its foil and gloss follow the tilt (the
	// --card-tilt-x/y and --card-foil-l/c/r properties, set by CardViewer).
	live?: boolean;
}) => {
	useTemplateFonts(template.fonts);
	const face: CardFace = side === "front" ? template.front : template.back;
	const colors = subject.team.colors;
	// Numbered and 1/1 versions color the frames that take it.
	const numbered = subject.tier?.of !== undefined;
	const tierColor = numbered ? subject.tier?.color : undefined;
	const foilColor = numbered ? subject.tier?.foil : undefined;
	const paint: Paint = (css) => teamCSS(css, colors, tierColor, foilColor);
	const scale = width / template.width;
	const draw: Draw = {
		paint,
		small: width * (window.devicePixelRatio || 1) <= SMALL_PX,
		live,
	};
	// A design that places no foil gets it laid over its front, lighter.
	const foilOver =
		side === "front" &&
		subject.tier &&
		cardShines(subject.tier.id) &&
		!face.pieces.some((piece) => piece.show === "foil")
			? subject.tier.id
			: undefined;
	const shineBox = template.shine ?? {
		x: 0,
		y: 0,
		w: template.width,
		h: template.height,
		radius: template.radius,
	};
	const gloss = template.gloss ?? 0.5;
	return (
		<div
			className="trading-card"
			style={{
				width,
				height: template.height * scale,
				position: "relative",
				overflow: "hidden",
				borderRadius: (template.radius ?? 0) * scale,
				flex: "none",
			}}
		>
			<div
				style={{
					position: "absolute",
					left: 0,
					top: 0,
					width: template.width,
					height: template.height,
					transform: `scale(${scale})`,
					transformOrigin: "0 0",
					background: paint(face.background),
					fontFamily: FALLBACK_FONT,
				}}
			>
				{face.pieces.map((piece, i) => (
					<Piece key={i} piece={piece} subject={subject} draw={draw} />
				))}
				{foilOver ? (
					<div
						style={{
							position: "absolute",
							left: shineBox.x,
							top: shineBox.y,
							width: shineBox.w,
							height: shineBox.h,
							borderRadius: shineBox.radius,
							overflow: "hidden",
							pointerEvents: "none",
						}}
					>
						<Foil id={foilOver} draw={draw} strength={0.7} />
					</div>
				) : null}
			</div>
			{live && gloss > 0 ? (
				<div className="trading-card-glare" style={{ opacity: gloss }} />
			) : null}
		</div>
	);
};
