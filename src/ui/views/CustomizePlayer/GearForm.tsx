import type { FaceConfig } from "facesjs";
import {
	type ChangeEvent,
	lazy,
	Suspense,
	useMemo,
	useState,
	type ReactNode,
} from "react";
import { OverlayTrigger, Popover } from "react-bootstrap";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import {
	BRANDED_PIECES,
	type BrandedPiece,
	GEAR_ROLES,
	GEAR_WHITE,
	gearHex,
	type GearColor,
	type GearTeam,
	type GearRole,
	type GearShoe,
	type GearSide,
	type Hand,
	KNEE_STYLES,
	type KneeStyle,
	MASK_KINDS,
	type MaskKind,
	piecesOf,
	type PlayerGear,
	type ShoeCutPick,
	type ShortsLength,
	type SockHeight,
	type SockStripes,
	TIGHTS_LENGTHS,
	type TightsLength,
	WRIST_WIDTHS,
	type WristWidth,
} from "../../../common/playerGear.ts";
import type { GearBrands } from "../../../common/realGear.ts";
import {
	readShoe,
	type RealShoe,
	type ShoesCommon,
	wornShoe,
} from "../../../common/realShoes.ts";
import {
	CALF_SLEEVES_FROM,
	gearWorn,
	nearestSock,
	shoeCutWorn,
	sockStripeShare,
} from "../LiveGame/court3d/gearEra.ts";
import { nearestLength, shortsWorn } from "../LiveGame/court3d/shortsEra.ts";
import type {
	GearPose,
	GearView,
	Worn,
} from "../LiveGame/court3d/GearPreview.tsx";
import { leftyByChance } from "../LiveGame/court3d/lefty.ts";
import { useGearPreviewSize } from "../../hooks/useGearPreviewSize.ts";

const GearPreview = lazy(() => import("../LiveGame/court3d/GearPreview.tsx"));

const ROLE_NAMES: Record<GearRole, string> = {
	team1: "Team 1",
	team2: "Team 2",
	team3: "Team 3",
	black: "Black",
	white: "White",
};

const isRole = (c: GearColor): c is GearRole =>
	(GEAR_ROLES as readonly string[]).includes(c);

export const Toggle = <T extends string>({
	options,
	value,
	onChange,
	label,
}: {
	options: readonly (readonly [T, string])[];
	value: T;
	onChange: (value: T) => void;
	label: string;
}) => (
	<div className="btn-group btn-group-sm" role="group" aria-label={label}>
		{options.map(([option, text]) => (
			<button
				key={option}
				type="button"
				className={`btn ${option === value ? "btn-secondary" : "btn-light-bordered"}`}
				onClick={() => {
					onChange(option);
				}}
			>
				{text}
			</button>
		))}
	</div>
);

// A drop-down in a row (its label the row's, or `label`).
const Pick = ({
	id,
	label,
	value,
	options,
	onChange,
}: {
	id?: string;
	label?: string;
	value: string;
	options: readonly (readonly [string, string])[];
	onChange: (value: string) => void;
}) => (
	<select
		id={id}
		aria-label={label}
		className="form-select form-select-sm"
		value={value}
		onChange={(event) => {
			onChange(event.target.value);
		}}
	>
		{options.map(([option, text]) => (
			<option key={option} value={option}>
				{text}
			</option>
		))}
	</select>
);

// A color: one of his team's, black, white, or one of its own - or, where
// `auto` is given, his own (undefined: `autoHex`, where it is known). Shown
// as itself, and picked from the colors themselves.
export const ColorPick = ({
	id,
	value,
	onChange,
	colors,
	label,
	auto,
	autoHex,
}: {
	id?: string;
	value: GearColor | undefined;
	onChange: (value: GearColor | undefined) => void;
	colors: [string, string, string];
	label: string;
	auto?: boolean;
	autoHex?: string;
}) => {
	const [show, setShow] = useState(false);
	const hex = value === undefined ? autoHex : gearHex(value, colors);
	const custom = value !== undefined && !isRole(value);
	const name =
		value === undefined ? "Auto" : isRole(value) ? ROLE_NAMES[value] : "Custom";
	const pick = (to: GearColor | undefined) => {
		onChange(to);
		setShow(false);
	};
	return (
		<OverlayTrigger
			trigger="click"
			placement="bottom"
			rootClose
			show={show}
			onToggle={setShow}
			overlay={
				<Popover>
					<Popover.Body className="gear-colors" aria-label={label}>
						{auto ? (
							<button
								type="button"
								className={`btn btn-sm ${value === undefined ? "btn-secondary" : "btn-light-bordered"}`}
								onClick={() => {
									pick(undefined);
								}}
							>
								Auto
							</button>
						) : null}
						{GEAR_ROLES.map((role) => (
							<button
								key={role}
								type="button"
								className="gear-swatch"
								aria-label={ROLE_NAMES[role]}
								aria-pressed={value === role}
								title={ROLE_NAMES[role]}
								style={{ background: gearHex(role, colors) }}
								onClick={() => {
									pick(role);
								}}
							/>
						))}
						<label
							className={`btn btn-sm mb-0 ${custom ? "btn-secondary" : "btn-light-bordered"}`}
						>
							Custom
							<input
								type="color"
								className="visually-hidden"
								value={(hex ?? "#808080").toLowerCase()}
								onChange={(event) => {
									onChange(event.target.value.toLowerCase() as GearColor);
								}}
							/>
						</label>
					</Popover.Body>
				</Popover>
			}
		>
			<button
				id={id}
				type="button"
				className="form-select form-select-sm gear-color"
				aria-label={`${label}: ${name}`}
				title={name}
			>
				{hex === undefined ? (
					name
				) : (
					<span className="gear-swatch" style={{ background: hex }} />
				)}
			</button>
		</OverlayTrigger>
	);
};

// One piece: its name, and beside it what is picked of it.
export const Row = ({
	id,
	label,
	picked,
	note,
	children,
}: {
	id: string;
	label: string;
	// (Set, not left on Auto: its name stands out.)
	picked?: boolean;
	note?: ReactNode;
	children: ReactNode;
}) => (
	<div className="gear-row">
		<label className={picked ? "fw-bold" : undefined} htmlFor={id}>
			{label}
		</label>
		<div className="gear-row-picks">{children}</div>
		{note}
	</div>
);

// The colors of a pair of shoes, under their row.
const SHOE_PARTS = [
	["color", "Upper"],
	["sole", "Sole"],
	["stripe", "Stripe"],
] as const;
export const ShoeColors = <T extends GearShoe>({
	value,
	colors,
	label,
	onChange,
}: {
	value: T;
	colors: [string, string, string];
	label: string;
	onChange: (value: T) => void;
}) => (
	<div className="gear-shoe-colors">
		{SHOE_PARTS.map(([part, text]) => (
			<span key={part}>
				{text}
				<ColorPick
					value={value[part]}
					colors={colors}
					label={`${label} ${text.toLowerCase()}`}
					onChange={(c) => {
						onChange({ ...value, [part]: c ?? value[part] });
					}}
				/>
			</span>
		))}
	</div>
);

// THE EDITOR'S LAYOUT: him, how he is shown beside him (under him where there
// is room for the pieces beside him), and the pieces.
export const GearLayout = ({
	preview,
	controls,
	children,
}: {
	preview: ReactNode;
	controls: ReactNode;
	children: ReactNode;
}) => (
	<div className="gear-editor">
		<div className="gear-editor-grid">
			<div className="gear-editor-preview">{preview}</div>
			<div className="gear-editor-controls">{controls}</div>
			<div className="gear-editor-form">{children}</div>
		</div>
	</div>
);

// A piece picked that nobody wore that season: it is shown as picked, and
// said to be out of its time.
const NotWorn = ({ worn, season }: { worn: boolean; season: number }) =>
	worn ? null : (
		<div className="gear-row-note text-body-secondary small">
			Not worn in {season}
		</div>
	);

const HAND_NAMES: Record<Hand, string> = { R: "Right", L: "Left" };

const SHORTS_NAMES: Record<ShortsLength, string> = {
	short: "Short",
	mid: "Mid-thigh",
	above: "Above the knee",
	knee: "To the knee",
};

const TIGHTS_NAMES: Record<TightsLength, string> = {
	full: "Full",
	three: "3/4",
	knee: "To the knee",
	shorts: "Compression",
};

const KNEE_NAMES: Record<KneeStyle, string> = {
	sleeve: "Sleeve",
	padded: "Padded",
	brace: "Brace",
	pad: "Old pad",
};

// Which fingers are taped (bits: see common/playerGear.ts).
const TAPED_NAMES = [
	[12, "Ring and little"],
	[6, "Middle and ring"],
	[3, "First and middle"],
	[8, "Little"],
	[4, "Ring"],
	[2, "Middle"],
	[1, "First"],
	[16, "Thumb"],
] as const;

const WRIST_NAMES: Record<WristWidth, string> = {
	thin: "Thin",
	wide: "Wide",
	long: "Long",
};

const MASK_NAMES: Record<MaskKind, string> = {
	clear: "Clear",
	black: "Black",
};

const SOCK_NAMES: Record<SockHeight, string> = {
	low: "Low",
	crew: "Crew",
	mid: "Mid-calf",
	long: "Long",
	high: "To the knee",
};

// Stripes round the top of the socks: Auto (undefined), none (null), or two
// or three, in colors of their own or Auto. (`worn`: the ones he has on.)
export const SockStripesPick = ({
	id,
	value,
	colors,
	worn,
	autoText = "Auto",
	onChange,
}: {
	id: string;
	value: SockStripes | null | undefined;
	colors: [string, string, string];
	worn?: readonly string[];
	autoText?: string;
	onChange: (value: SockStripes | null | undefined) => void;
}) => (
	<>
		<Pick
			id={id}
			value={value === null ? "none" : value ? String(value.n) : "auto"}
			options={[
				["auto", autoText],
				["none", "None"],
				["2", "Two"],
				["3", "Three"],
			]}
			onChange={(to) => {
				if (to === "auto") {
					onChange(undefined);
				} else if (to === "none") {
					onChange(null);
				} else {
					const n = to === "3" ? 3 : 2;
					onChange({
						n,
						...(value?.color ? { color: value.color } : {}),
						...(n === 3 && value?.middle ? { middle: value.middle } : {}),
					});
				}
			}}
		/>
		{value ? (
			<ColorPick
				auto
				value={value.color}
				autoHex={worn?.[0]}
				colors={colors}
				label="Sock stripes color"
				onChange={(c) => {
					const { color: _, ...rest } = value;
					onChange({ ...rest, ...(c ? { color: c } : {}) });
				}}
			/>
		) : null}
		{value?.n === 3 ? (
			<ColorPick
				auto
				value={value.middle}
				autoHex={worn?.[1]}
				colors={colors}
				label="Middle stripe color"
				onChange={(c) => {
					const { middle: _, ...rest } = value;
					onChange({ ...rest, ...(c ? { middle: c } : {}) });
				}}
			/>
		) : null}
	</>
);

const CUT_NAMES: Record<ShoeCutPick, string> = {
	low: "Low",
	mid: "Mid",
	high: "High",
	canvas: "Canvas",
};

export const GEAR_VIEWS = [
	["full", "Full"],
	["upper", "Top"],
	["lower", "Legs"],
	["feet", "Feet"],
] as const;
export const GEAR_UNIFORMS = [
	["home", "Home"],
	["away", "Road"],
] as const;
export const GEAR_POSES = [
	["stand", "Stand"],
	["shoot", "Shoot"],
	["defend", "Defend"],
] as const;

// The pieces, by the part of him they are on - each part a close look of its
// own at him.
type Part = Exclude<GearView, "full"> | "brands";
const PARTS = [
	["upper", "Top"],
	["lower", "Legs"],
	["feet", "Feet"],
] as const;
// (And whose they are, all of him.)
const BRANDS_PART = ["brands", "Brands"] as const;
const BRANDED_NAMES: Record<BrandedPiece, string> = {
	band: "Headband",
	sleeve: "Arm sleeve",
	wrist: "Wristband",
	elbow: "Elbow pad",
	tights: "Tights",
	knee: "Knee sleeve",
	calf: "Calf sleeve",
	sock: "Socks",
	ankle: "Ankle brace",
};

const SIDES = [
	["R", "Right"],
	["L", "Left"],
	["RL", "Both"],
] as const;
const SLEEVE_ARMS = [
	["shoot", "Shooting"],
	["other", "Other"],
	["both", "Both"],
] as const;
const SLEEVE_LENGTHS = [
	["full", "Full"],
	["forearm", "Forearm"],
	["upper", "Upper arm"],
] as const;
type Sleeve = NonNullable<PlayerGear["sleeve"]>;

type SidedKey =
	| "wrist"
	| "tights"
	| "knee"
	| "calf"
	| "elbow"
	| "ankle"
	| "tape";
// Which of a piece's keys says the side of him it is on.
const SIDE_KEY = {
	wrist: "arms",
	elbow: "arms",
	tape: "hands",
	tights: "legs",
	knee: "legs",
	calf: "legs",
	ankle: "legs",
} as const;
// A piece with two sides to him, whichever it is.
type Sided = {
	arms?: GearSide;
	legs?: GearSide;
	hands?: GearSide;
	color?: GearColor;
	length?: TightsLength;
	width?: WristWidth;
	style?: KneeStyle;
	fingers?: number;
};
// The kinds some of them come in: where it is said, what it is if it isn't,
// and what there is.
const KINDS: Partial<
	Record<
		SidedKey,
		{
			key: "length" | "width" | "style" | "fingers";
			label: string;
			unset: string;
			options: readonly (readonly [string, string])[];
		}
	>
> = {
	wrist: {
		key: "width",
		label: "Wristband width",
		unset: "wide",
		options: WRIST_WIDTHS.map((w) => [w, WRIST_NAMES[w]] as const),
	},
	tape: {
		key: "fingers",
		label: "Fingers taped",
		unset: "auto",
		options: [
			["auto", "Auto"],
			...TAPED_NAMES.map(([bits, text]) => [String(bits), text] as const),
		],
	},
	tights: {
		key: "length",
		label: "Tights length",
		unset: "full",
		options: TIGHTS_LENGTHS.map((l) => [l, TIGHTS_NAMES[l]] as const),
	},
	knee: {
		key: "style",
		label: "Knee style",
		unset: "sleeve",
		options: KNEE_STYLES.map((k) => [k, KNEE_NAMES[k]] as const),
	},
};

const nameOf = (
	options: readonly (readonly [string, string])[],
	value: string,
) => options.find(([option]) => option === value)?.[1];
const autoOf = (text: string | undefined) => (text ? `Auto (${text})` : "Auto");

// THE GEAR HE WEARS IN THE 3D GAME: each piece his own (Auto) unless picked
// here (see common/playerGear.ts), shown on him as it is picked.
export const GearForm = ({
	pid,
	faceJSON,
	gear,
	gearTeam,
	jerseyNumber,
	lastName,
	hgt,
	weight,
	season,
	seasonPick,
	realShoe,
	realGear,
	age,
	realShoeList,
	realShoesCommon,
	shoeMaker,
	realGearBrands,
	copyFrom,
	footer,
	onChange,
}: {
	pid: number | undefined;
	// His face as it stands in the editor (JSON), if he has a cartoon face.
	faceJSON: string | undefined;
	gear: PlayerGear | undefined;
	gearTeam: GearTeam | undefined;
	jerseyNumber: string;
	lastName: string;
	hgt: number;
	weight: number;
	season: number;
	// The seasons before this one he can be shown in (his looks' seasons -
	// see CustomizePlayer's), and which is shown (undefined: the latest).
	seasonPick?: {
		value: number | undefined;
		options: number[];
		onChange: (event: ChangeEvent<HTMLSelectElement>) => void;
	};
	// The real shoes Real Team Info has him in (his own, on Auto), and those
	// it lists to pick from (see common/realShoes.ts).
	realShoe: string | undefined;
	// What the real man wore this season, from Real Team Info (his own, on
	// Auto).
	realGear?: PlayerGear;
	age?: number;
	realShoeList: Record<string, RealShoe>;
	// And what the league wore of them, and whose he is known to wear.
	realShoesCommon: ShoesCommon;
	shoeMaker?: string;
	// The makers the rest of it can be picked from (see common/realGear.ts).
	realGearBrands: GearBrands;
	// Whose gear his can be copied from: the players with picks of their own.
	copyFrom?: { pid: number; name: string; gear: PlayerGear }[];
	// Under the pieces.
	footer?: ReactNode;
	onChange: (gear: PlayerGear | undefined) => void;
}) => {
	const size = useGearPreviewSize();
	const face = useMemo((): FaceConfig | undefined => {
		if (faceJSON === undefined) {
			return undefined;
		}
		try {
			return JSON.parse(faceJSON);
		} catch {
			return undefined;
		}
	}, [faceJSON]);
	const [side, setSide] = useState<"home" | "away">("home");
	// The part of him whose pieces are listed, and whether he is seen close in
	// on it, or all of him.
	const [part, setPart] = useState<Part>("upper");
	const [close, setClose] = useState(false);
	const [pose, setPose] = useState<GearPose>("stand");
	const colors = gearTeam?.colors ?? DEFAULT_TEAM_COLORS;
	const picks = gear ?? {};
	// WHAT HE HAS ON, as the preview dresses him: what Auto comes to for him.
	// (A player being made has none of his own yet.)
	const [wornNow, setWorn] = useState<Worn>();
	const worn = pid === undefined ? undefined : wornNow;
	const maskOn =
		worn?.onFace === "clear" || worn?.onFace === "black"
			? worn.onFace
			: undefined;
	// The hand he has on Auto: the real man's, or by chance (see lefty.ts).
	const autoHand: Hand | undefined =
		realGear?.hand ??
		(pid === undefined ? undefined : leftyByChance(pid) ? "L" : "R");

	const set = <K extends keyof PlayerGear>(
		key: K,
		value: PlayerGear[K] | "auto",
	) => {
		const next: PlayerGear = { ...picks };
		if (value === "auto") {
			delete next[key];
		} else {
			next[key] = value;
		}
		onChange(Object.keys(next).length > 0 ? next : undefined);
	};

	// Gear he could really have on (see court3d/randomGear.ts).
	const randomize = async () => {
		const { randomGear } = await import("../LiveGame/court3d/randomGear.ts");
		onChange(
			randomGear(Math.floor(Math.random() * 2 ** 31), {
				pid: pid ?? 0,
				dress: gearTeam,
				colors,
				season,
				age,
				hand: picks.hand,
				real: realGear,
				shoes: { list: realShoeList, common: realShoesCommon },
				maker: shoeMaker,
			}),
		);
	};

	// The real shoes to pick from, by brand.
	const brands = useMemo(() => {
		const byBrand = new Map<string, [string, RealShoe][]>();
		for (const [id, shoe] of Object.entries(realShoeList)) {
			const brand = byBrand.get(shoe.brand) ?? [];
			brand.push([id, shoe]);
			byBrand.set(shoe.brand, brand);
		}
		return [...byBrand].sort(([a], [b]) => a.localeCompare(b));
	}, [realShoeList]);

	// His sleeve - as picked, or, on Auto, as he has it on.
	const sleeve = picks.sleeve;
	const hand = picks.hand ?? autoHand ?? (leftyByChance(pid ?? 0) ? "L" : "R");
	const sleeveOn: Sleeve | undefined =
		sleeve ??
		(sleeve === undefined && worn?.gear.sleeve
			? {
					arm:
						worn.gear.sleeve.arms === "RL"
							? "both"
							: worn.gear.sleeve.arms === hand
								? "shoot"
								: "other",
					length: worn.gear.sleeve.upper
						? "upper"
						: worn.gear.sleeve.elbow
							? "forearm"
							: "full",
				}
			: undefined);

	// A piece on a side of him, or both. One he has on by himself shows its
	// kind and its color too: changing either picks it for him as it is.
	const sided = (
		key: SidedKey,
		id: string,
		label: string,
		// Whether anybody wore it the season shown.
		inSeason = true,
	) => {
		const which = SIDE_KEY[key];
		const kind = KINDS[key];
		const v = picks[key] as Sided | null | undefined;
		const own = worn?.gear[key] as
			| (Omit<Sided, "color"> & { color?: string })
			| undefined;
		let on: Sided | undefined = v ?? undefined;
		if (v === undefined && own) {
			const { color: _, ...rest } = own;
			on = rest;
		}
		const put = (to: Sided) => {
			set(key, to as PlayerGear[typeof key]);
		};
		return (
			<Row
				id={id}
				label={label}
				picked={v !== undefined}
				note={v ? <NotWorn worn={inSeason} season={season} /> : null}
			>
				<Pick
					id={id}
					value={v === null ? "none" : v === undefined ? "auto" : v[which]!}
					options={[
						[
							"auto",
							v === undefined && worn
								? autoOf(own ? nameOf(SIDES, own[which]!) : "None")
								: "Auto",
						],
						["none", "None"],
						...SIDES,
					]}
					onChange={(to) => {
						if (to === "auto") {
							set(key, "auto");
						} else if (to === "none") {
							set(key, null);
						} else {
							put({ ...on, [which]: to as GearSide });
						}
					}}
				/>
				{on && kind ? (
					<Pick
						label={kind.label}
						value={String(on[kind.key] ?? kind.unset)}
						options={kind.options}
						onChange={(to) => {
							const { [kind.key]: _, ...rest } = on;
							put({
								...rest,
								...(to === kind.unset
									? {}
									: { [kind.key]: kind.key === "fingers" ? Number(to) : to }),
							});
						}}
					/>
				) : null}
				{on ? (
					<ColorPick
						auto
						value={on.color}
						// (Tape with no color of its own is white.)
						autoHex={own?.color ?? (key === "tape" ? GEAR_WHITE : undefined)}
						colors={colors}
						label={`${label} color`}
						onChange={(c) => {
							const { color: _, ...rest } = on;
							if (c || v) {
								put({ ...rest, ...(c ? { color: c } : {}) });
							}
						}}
					/>
				) : null}
			</Row>
		);
	};

	// One of a few, or Auto.
	const oneOf = <K extends "hand" | "shorts" | "cut" | "sockTop">(
		key: K,
		id: string,
		names: Record<string, string>,
		own: string | undefined,
	) => (
		<Pick
			id={id}
			value={picks[key] ?? "auto"}
			options={[
				[
					"auto",
					autoOf(
						own === undefined || picks[key] !== undefined
							? undefined
							: names[own],
					),
				],
				...Object.entries(names),
			]}
			onChange={(to) => {
				set(key, to as PlayerGear[K] | "auto");
			}}
		/>
	);

	// A pair of shoes: his own, the road pair the same as the first.
	const shoes = (
		key: "shoe" | "shoeRoad",
		id: string,
		label: string,
		unset: string,
	) => {
		const pick = picks[key];
		const art = pick?.art;
		const realId =
			art === undefined
				? undefined
				: Object.keys(realShoeList).find(
						(i) => wornShoe(realShoeList[i]!) === art,
					);
		const value =
			pick === undefined
				? "auto"
				: art === undefined
					? "picked"
					: realId !== undefined
						? `real:${realId}`
						: "art";
		return (
			<>
				<Row id={id} label={label} picked={pick !== undefined}>
					<select
						id={id}
						className="form-select form-select-sm"
						value={value}
						onChange={(event) => {
							const to = event.target.value;
							if (to === "auto") {
								set(key, "auto");
							} else if (to === "picked") {
								set(key, { color: "black", sole: "white", stripe: "team1" });
							} else if (to.startsWith("real:")) {
								const shoe = realShoeList[to.slice(5)];
								if (shoe) {
									// (In the colors he has on, if they are picked.)
									set(key, {
										color: pick?.color ?? "white",
										sole: pick?.sole ?? "white",
										stripe: pick?.stripe ?? "team1",
										art: wornShoe(shoe),
									});
								}
							}
						}}
					>
						<option value="auto">{unset}</option>
						<option value="picked">Custom</option>
						{value === "art" ? <option value="art">Picture</option> : null}
						{brands.map(([brand, list]) => (
							<optgroup key={brand} label={brand}>
								{list.map(([i, shoe]) => (
									<option key={i} value={`real:${i}`}>
										{shoe.name}
									</option>
								))}
							</optgroup>
						))}
					</select>
				</Row>
				{pick && (art === undefined || readShoe(art).paint) ? (
					<ShoeColors
						value={pick}
						colors={colors}
						label={label}
						onChange={(to) => {
							set(key, to);
						}}
					/>
				) : null}
			</>
		);
	};

	// Whose a piece of his is - or, `piece` not said, all of them.
	const gearBrands = Object.values(realGearBrands).sort((a, b) =>
		a.name.localeCompare(b.name),
	);
	const brandRow = (piece: BrandedPiece | undefined) => {
		const id = `customize-player-gear-brand-${piece ?? "all"}`;
		const his = (piece ? [piece] : BRANDED_PIECES).map(
			(x) => picks.brands?.[x],
		);
		const same = his.every((mark) => mark === his[0]);
		const mark = his[0];
		const value = !same
			? "mixed"
			: mark === undefined
				? "auto"
				: (mark ?? "none");
		return (
			<Row
				key={id}
				id={id}
				label={piece ? BRANDED_NAMES[piece] : "All"}
				picked={piece !== undefined && mark !== undefined}
			>
				<Pick
					id={id}
					value={value}
					options={[
						...(same ? [] : [["mixed", "Mixed"] as const]),
						["auto", "Auto"],
						["none", "None"],
						...gearBrands.map((brand) => [brand.mark, brand.name] as const),
						// (Picked before the list changed.)
						...(typeof mark === "string" &&
						same &&
						!gearBrands.some((brand) => brand.mark === mark)
							? [[mark, "Picture"] as const]
							: []),
					]}
					onChange={(to) => {
						if (to === "mixed") {
							return;
						}
						const next = { ...picks.brands };
						for (const x of piece ? [piece] : BRANDED_PIECES) {
							if (to === "auto") {
								delete next[x];
							} else {
								next[x] = to === "none" ? null : to;
							}
						}
						set("brands", Object.keys(next).length > 0 ? next : "auto");
					}}
				/>
			</Row>
		);
	};

	const teeOn = picks.tee ?? (picks.tee === undefined && worn?.gear.tee);

	return (
		<GearLayout
			preview={
				<Suspense fallback={<div style={size} />}>
					<GearPreview
						pid={pid ?? 0}
						face={face}
						picks={gear}
						realShoe={realShoe}
						real={realGear}
						age={age}
						dress={gearTeam}
						skins={gearTeam?.jerseySkins}
						side={side}
						wordmark={
							side === "home"
								? (gearTeam?.name ?? "")
								: (gearTeam?.region ?? "")
						}
						jerseyNumber={jerseyNumber}
						lastName={lastName}
						hgt={hgt}
						weight={weight}
						season={season}
						view={close && part !== "brands" ? part : "full"}
						pose={pose}
						width={size.width}
						height={size.height}
						onWorn={setWorn}
					/>
				</Suspense>
			}
			controls={
				<>
					<Toggle
						label="Uniform"
						options={GEAR_UNIFORMS}
						value={side}
						onChange={setSide}
					/>
					<Toggle
						label="View"
						options={[
							["full", "Full"],
							["close", "Close up"],
						]}
						value={close ? "close" : "full"}
						onChange={(to) => {
							setClose(to === "close");
						}}
					/>
					<Toggle
						label="Pose"
						options={GEAR_POSES}
						value={pose}
						onChange={setPose}
					/>
					{seasonPick && seasonPick.options.length > 0 ? (
						<select
							className="form-select form-select-sm"
							aria-label="Season"
							title="Season"
							value={seasonPick.value ?? "current"}
							onChange={seasonPick.onChange}
						>
							<option value="current">Current</option>
							{seasonPick.options.map((year) => (
								<option key={year} value={year}>
									{year}
								</option>
							))}
						</select>
					) : null}
					{copyFrom && copyFrom.length > 0 ? (
						<select
							className="form-select form-select-sm"
							aria-label="Copy gear from"
							value=""
							onChange={(event) => {
								const from = copyFrom.find(
									(other) => String(other.pid) === event.target.value,
								);
								if (from) {
									onChange({
										...piecesOf(from.gear),
										...(picks.hand ? { hand: picks.hand } : {}),
									});
								}
							}}
						>
							<option value="">Copy from…</option>
							{copyFrom.map((other) => (
								<option key={other.pid} value={other.pid}>
									{other.name}
								</option>
							))}
						</select>
					) : null}
					<button
						type="button"
						className="btn btn-light-bordered btn-sm"
						title="Realistic random gear"
						onClick={randomize}
					>
						Random
					</button>
					{piecesOf(gear) ? (
						<button
							type="button"
							className="btn btn-light-bordered btn-sm"
							onClick={() => {
								// (His hand stays his own.)
								onChange(picks.hand ? { hand: picks.hand } : undefined);
							}}
						>
							Reset to auto
						</button>
					) : null}
				</>
			}
		>
			<ul className="nav nav-tabs nav-fill mb-2">
				{[
					...PARTS,
					...(gearBrands.length > 0 ? ([BRANDS_PART] as const) : []),
				].map(([key, text]) => (
					<li key={key} className="nav-item">
						<button
							type="button"
							className={`nav-link ${key === part ? "active" : ""}`}
							aria-current={key === part ? "true" : undefined}
							onClick={() => {
								setPart(key);
								setClose(true);
							}}
						>
							{text}
						</button>
					</li>
				))}
			</ul>

			{part === "upper" ? (
				<>
					<Row
						id="customize-player-gear-hand"
						label="Shooting hand"
						picked={picks.hand !== undefined}
					>
						{oneOf("hand", "customize-player-gear-hand", HAND_NAMES, autoHand)}
					</Row>
					<Row
						id="customize-player-gear-sleeve"
						label="Arm sleeve"
						picked={sleeve !== undefined}
						note={
							sleeve ? (
								<NotWorn worn={gearWorn("sleeve", season)} season={season} />
							) : null
						}
					>
						<Pick
							id="customize-player-gear-sleeve"
							value={
								sleeve === null
									? "none"
									: sleeve === undefined
										? "auto"
										: sleeve.arm
							}
							options={[
								[
									"auto",
									sleeve === undefined && worn
										? autoOf(
												sleeveOn ? nameOf(SLEEVE_ARMS, sleeveOn.arm) : "None",
											)
										: "Auto",
								],
								["none", "None"],
								...SLEEVE_ARMS,
							]}
							onChange={(to) => {
								if (to === "auto") {
									set("sleeve", "auto");
								} else if (to === "none") {
									set("sleeve", null);
								} else {
									set("sleeve", {
										length: "full",
										...sleeveOn,
										arm: to as Sleeve["arm"],
									});
								}
							}}
						/>
						{sleeveOn ? (
							<>
								<Pick
									label="Arm sleeve length"
									value={sleeveOn.length}
									options={SLEEVE_LENGTHS}
									onChange={(to) => {
										set("sleeve", {
											...sleeveOn,
											length: to as Sleeve["length"],
										});
									}}
								/>
								<ColorPick
									auto
									value={sleeveOn.color}
									autoHex={worn?.gear.sleeve?.color}
									colors={colors}
									label="Arm sleeve color"
									onChange={(c) => {
										const { color: _, ...rest } = sleeveOn;
										if (c || sleeve) {
											set("sleeve", { ...rest, ...(c ? { color: c } : {}) });
										}
									}}
								/>
							</>
						) : null}
					</Row>
					{sided(
						"wrist",
						"customize-player-gear-wrist",
						"Wristband",
						gearWorn("wrist", season),
					)}
					{sided("elbow", "customize-player-gear-elbow", "Elbow pad")}
					{sided("tape", "customize-player-gear-tape", "Finger tape")}
					<Row
						id="customize-player-gear-tee"
						label="Undershirt"
						picked={picks.tee !== undefined}
						note={
							picks.tee ? (
								<NotWorn worn={gearWorn("tee", season)} season={season} />
							) : null
						}
					>
						<Pick
							id="customize-player-gear-tee"
							value={
								picks.tee === null
									? "none"
									: picks.tee === undefined
										? "auto"
										: "worn"
							}
							options={[
								[
									"auto",
									picks.tee === undefined && worn
										? autoOf(teeOn ? "Worn" : "None")
										: "Auto",
								],
								["none", "None"],
								["worn", "Worn"],
							]}
							onChange={(to) => {
								set(
									"tee",
									to === "auto" ? "auto" : to === "none" ? null : "white",
								);
							}}
						/>
						{teeOn ? (
							<ColorPick
								auto={!picks.tee}
								value={picks.tee ?? undefined}
								autoHex={worn?.gear.tee}
								colors={colors}
								label="Undershirt color"
								onChange={(c) => {
									set("tee", c ?? "auto");
								}}
							/>
						) : null}
					</Row>
					<Row
						id="customize-player-gear-mask"
						label="Face mask"
						picked={picks.mask !== undefined}
					>
						<Pick
							id="customize-player-gear-mask"
							value={
								picks.mask === undefined
									? "auto"
									: picks.mask === false
										? "none"
										: picks.mask === true
											? (maskOn ?? "clear")
											: picks.mask
							}
							options={[
								[
									"auto",
									picks.mask === undefined && worn
										? autoOf(maskOn ? MASK_NAMES[maskOn] : "None")
										: "Auto",
								],
								["none", "None"],
								...MASK_KINDS.map((kind) => [kind, MASK_NAMES[kind]] as const),
							]}
							onChange={(to) => {
								set(
									"mask",
									to === "auto"
										? "auto"
										: to === "none"
											? false
											: (to as MaskKind),
								);
							}}
						/>
					</Row>
					<Row
						id="customize-player-gear-goggles"
						label="Goggles"
						picked={picks.goggles !== undefined}
					>
						<Pick
							id="customize-player-gear-goggles"
							value={
								picks.goggles === undefined
									? "auto"
									: picks.goggles
										? "worn"
										: "none"
							}
							options={[
								[
									"auto",
									picks.goggles === undefined && worn
										? autoOf(worn.onFace === "goggles" ? "Worn" : "None")
										: "Auto",
								],
								["none", "None"],
								["worn", "Worn"],
							]}
							onChange={(to) => {
								set("goggles", to === "auto" ? "auto" : to === "worn");
							}}
						/>
					</Row>
				</>
			) : part === "lower" ? (
				<>
					<Row
						id="customize-player-gear-shorts"
						label="Shorts"
						picked={picks.shorts !== undefined}
						note={
							picks.shorts ? (
								<NotWorn
									worn={shortsWorn(picks.shorts, season)}
									season={season}
								/>
							) : null
						}
					>
						{oneOf(
							"shorts",
							"customize-player-gear-shorts",
							SHORTS_NAMES,
							worn && nearestLength(worn.hem),
						)}
					</Row>
					{sided(
						"tights",
						"customize-player-gear-tights",
						"Tights",
						gearWorn("tights", season),
					)}
					{sided(
						"knee",
						"customize-player-gear-knee",
						"Knee sleeve",
						gearWorn("knee", season),
					)}
					{sided(
						"calf",
						"customize-player-gear-calf",
						"Calf sleeve",
						season >= CALF_SLEEVES_FROM,
					)}
				</>
			) : part === "brands" ? (
				<>
					{brandRow(undefined)}
					{BRANDED_PIECES.map((piece) => brandRow(piece))}
				</>
			) : (
				<>
					{shoes("shoe", "customize-player-gear-shoes", "Shoes", "Auto")}
					{shoes(
						"shoeRoad",
						"customize-player-gear-shoes-road",
						"Road shoes",
						"Same",
					)}
					<Row
						id="customize-player-gear-cut"
						label="Shoe cut"
						picked={picks.cut !== undefined}
						note={
							picks.cut ? (
								<NotWorn
									worn={shoeCutWorn(picks.cut, season)}
									season={season}
								/>
							) : null
						}
					>
						{oneOf(
							"cut",
							"customize-player-gear-cut",
							CUT_NAMES,
							worn && (worn.gear.cut ?? "mid"),
						)}
					</Row>
					<Row
						id="customize-player-gear-sock-top"
						label="Socks"
						picked={picks.sockTop !== undefined || picks.sock !== undefined}
					>
						{oneOf(
							"sockTop",
							"customize-player-gear-sock-top",
							SOCK_NAMES,
							worn && nearestSock(worn.gear.sockTop),
						)}
						<ColorPick
							auto
							value={picks.sock}
							autoHex={worn?.gear.sock}
							colors={colors}
							label="Socks color"
							onChange={(c) => {
								set("sock", c ?? "auto");
							}}
						/>
					</Row>
					<Row
						id="customize-player-gear-sock-stripes"
						label="Sock stripes"
						picked={picks.sockStripes !== undefined}
						note={
							picks.sockStripes ? (
								<NotWorn worn={sockStripeShare(season) > 0} season={season} />
							) : null
						}
					>
						<SockStripesPick
							id="customize-player-gear-sock-stripes"
							value={picks.sockStripes}
							colors={colors}
							worn={worn?.gear.sockStripes}
							autoText={
								picks.sockStripes === undefined && worn
									? autoOf(
											worn.gear.sockStripes
												? worn.gear.sockStripes.length === 3
													? "Three"
													: "Two"
												: "None",
										)
									: "Auto"
							}
							onChange={(v) => {
								set("sockStripes", v === undefined ? "auto" : v);
							}}
						/>
					</Row>
					{sided("ankle", "customize-player-gear-ankle", "Ankle brace")}
				</>
			)}
			{footer}
		</GearLayout>
	);
};
