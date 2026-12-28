import type { FaceConfig } from "facesjs";
import {
	type ChangeEvent,
	lazy,
	Suspense,
	useEffect,
	useEffectEvent,
	useMemo,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { OverlayTrigger, Popover } from "react-bootstrap";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import type { Hurt } from "../../../common/hurtGear.ts";
import {
	BRANDED_PIECES,
	type BrandedPiece,
	GEAR_BLACK,
	GEAR_ROLES,
	GEAR_WHITE,
	gearHex,
	type GearColor,
	type GearFrom,
	type GearTeam,
	type GearRole,
	type GearShoe,
	type GearSide,
	type Hand,
	HANDS,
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
	UNIFORM,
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

const randomSeed = () => Math.floor(Math.random() * 2 ** 31);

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

// What a piece with no color of its own is in (see common/playerGear.ts).
const MATCH = "Match uniform";

// A color: one of his team's, black, white, or one of its own - or, where
// `unset` says what that is, none of these (undefined: `unsetHex`, where it
// is known). Shown as itself, and picked from the colors themselves.
export const ColorPick = ({
	id,
	value,
	onChange,
	colors,
	label,
	unset,
	unsetHex,
}: {
	id?: string;
	value: GearColor | undefined;
	onChange: (value: GearColor | undefined) => void;
	colors: [string, string, string];
	label: string;
	unset?: string;
	unsetHex?: string;
}) => {
	const [show, setShow] = useState(false);
	const hex = value === undefined ? unsetHex : gearHex(value, colors);
	const custom = value !== undefined && !isRole(value);
	const name =
		value === undefined
			? (unset ?? "None")
			: isRole(value)
				? ROLE_NAMES[value]
				: "Custom";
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
						{unset ? (
							<button
								type="button"
								className={`btn btn-sm ${value === undefined ? "btn-secondary" : "btn-light-bordered"}`}
								onClick={() => {
									pick(undefined);
								}}
							>
								{unset}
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
	// (Set, where it need not be: its name stands out.)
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

// Stripes round the top of the socks: none (null), or two or three, in colors
// of their own or the team's - or not said (undefined), where `unset` says
// what that is. (`worn`: the ones he has on.)
export const SockStripesPick = ({
	id,
	value,
	colors,
	worn,
	unset,
	onChange,
}: {
	id: string;
	value: SockStripes | null | undefined;
	colors: [string, string, string];
	worn?: readonly string[];
	unset?: string;
	onChange: (value: SockStripes | null | undefined) => void;
}) => (
	<>
		<Pick
			id={id}
			value={value === null ? "none" : value ? String(value.n) : "unset"}
			options={[
				...(unset ? [["unset", unset] as const] : []),
				["none", "None"],
				["2", "Two"],
				["3", "Three"],
			]}
			onChange={(to) => {
				if (to === "unset") {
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
				unset={MATCH}
				value={value.color}
				unsetHex={worn?.[0]}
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
				unset={MATCH}
				value={value.middle}
				unsetHex={worn?.[1]}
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
		// (Not said: his own - see figure.ts tapeFingers.)
		unset: "",
		options: TAPED_NAMES.map(([bits, text]) => [String(bits), text] as const),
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

// The color of a piece he has on for an injury, as it would be picked.
const plainColor = (hex: string | undefined): GearColor | undefined =>
	hex === GEAR_WHITE ? "white" : hex === GEAR_BLACK ? "black" : undefined;

// THE GEAR HE WEARS IN THE 3D GAME: every piece as he has it on, each of them
// his to change. Any of it changed, all of it is saved (see
// common/playerGear.ts `whole`), and that is what he wears.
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
	hurt,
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
	// The real shoes Real Team Info has him in, and those it lists to pick
	// from (see common/realShoes.ts).
	realShoe: string | undefined;
	// What the real man wore this season, from Real Team Info.
	realGear?: PlayerGear;
	age?: number;
	hurt?: Hurt[];
	realShoeList: Record<string, RealShoe>;
	// And what the league wore of them, and whose he is known to wear.
	realShoesCommon: ShoesCommon;
	shoeMaker?: string;
	// The makers the rest of it can be picked from (see common/realGear.ts).
	realGearBrands: GearBrands;
	// Whose gear his can be copied from.
	copyFrom?: GearFrom[];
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
	// WHAT HE HAS ON, as the preview dresses him - and all of it as it would be
	// saved, what he wears for an injury left out (see court3d/ownGear.ts).
	const [worn, setWorn] = useState<Worn>();
	const his: PlayerGear = gear?.whole ? gear : (worn?.whole ?? gear ?? {});
	const maskOn =
		worn?.onFace === "clear" || worn?.onFace === "black"
			? worn.onFace
			: undefined;
	// The hand he was born with: the real man's, or by chance (see lefty.ts).
	const bornHand: Hand =
		realGear?.hand ?? (leftyByChance(pid ?? 0) ? "L" : "R");
	const hand = gear?.hand ?? bornHand;

	const put = (next: PlayerGear) => {
		onChange(Object.keys(next).length > 0 ? next : undefined);
	};
	// (Undefined: left out.)
	const set = <K extends keyof PlayerGear>(
		key: K,
		value: PlayerGear[K] | undefined,
	) => {
		const { [key]: _, ...next } = his;
		put(value === undefined ? next : { ...next, [key]: value });
	};
	// (His hand is no piece of gear: the rest isn't saved with it.)
	const setHand = (to: Hand) => {
		const { hand: _, ...rest } = gear ?? {};
		put(pid !== undefined && to === bornHand ? rest : { ...rest, hand: to });
	};

	// Gear he could really have on (see court3d/randomGear.ts).
	const randomize = async (withHand = gear?.hand) => {
		const { randomGear } = await import("../LiveGame/court3d/randomGear.ts");
		onChange(
			randomGear(randomSeed(), {
				pid: pid ?? 0,
				dress: gearTeam,
				colors,
				season,
				age,
				hand: withHand,
				real: realGear,
				shoes: { list: realShoeList, common: realShoesCommon },
				maker: shoeMaker,
			}),
		);
	};
	// A player being made has gear from the start too, and a hand.
	const dressed = useRef(false);
	const dressNew = useEffectEvent(() => {
		if (pid === undefined && gear === undefined && !dressed.current) {
			dressed.current = true;
			void randomize(leftyByChance(randomSeed()) ? "L" : "R");
		}
	});
	useEffect(() => {
		dressNew();
	}, []);

	const copy = async (from: GearFrom) => {
		let all = from.gear;
		if (!all.whole) {
			const [{ wholeGear }, { kitsFor }] = await Promise.all([
				import("../LiveGame/court3d/ownGear.ts"),
				import("../LiveGame/court3d/figure.ts"),
			]);
			all = wholeGear(from.pid, kitsFor(gearTeam, gearTeam), {
				colors,
				picks: from.gear,
				realShoe: from.realShoe,
				season,
				real: from.realGear,
				age: from.age,
			});
		}
		put({ ...piecesOf(all), ...(gear?.hand ? { hand: gear.hand } : {}) });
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

	// His sleeve: his own, or on for an injury.
	const injurySleeve = his.sleeve === undefined ? worn?.gear.sleeve : undefined;
	const sleeve: Sleeve | null | undefined =
		his.sleeve ??
		(injurySleeve && {
			arm:
				injurySleeve.arms === "RL"
					? "both"
					: injurySleeve.arms === hand
						? "shoot"
						: "other",
			length: injurySleeve.elbow ? "forearm" : "full",
		});

	// A piece on a side of him, or both.
	const sided = (
		key: SidedKey,
		id: string,
		label: string,
		// Whether anybody wore it the season shown.
		inSeason = true,
	) => {
		const which = SIDE_KEY[key];
		const kind = KINDS[key];
		const saved = his[key] as Sided | null | undefined;
		const drawn = worn?.gear[key] as
			| (Omit<Sided, "color"> & { color?: string })
			| undefined;
		// (On for an injury: as it is drawn.)
		const injury = saved === undefined ? drawn : undefined;
		const color = plainColor(injury?.color);
		const on: Sided | null | undefined =
			saved ??
			(injury && { ...injury, color: undefined, ...(color && { color }) });
		const putOn = (to: Sided) => {
			// (Nothing in it that isn't said.)
			const said = Object.fromEntries(
				Object.entries(to).filter(([, value]) => value !== undefined),
			);
			set(key, said as PlayerGear[typeof key]);
		};
		return (
			<Row
				id={id}
				label={label}
				note={saved ? <NotWorn worn={inSeason} season={season} /> : null}
			>
				<Pick
					id={id}
					value={on ? on[which]! : "none"}
					options={[["none", "None"], ...SIDES]}
					onChange={(to) => {
						if (to === "none") {
							set(key, null);
						} else {
							putOn({ ...on, [which]: to as GearSide });
						}
					}}
				/>
				{on && kind ? (
					<Pick
						label={kind.label}
						value={String(on[kind.key] ?? drawn?.[kind.key] ?? kind.unset)}
						options={kind.options}
						onChange={(to) => {
							putOn({
								...on,
								[kind.key]:
									to === kind.unset
										? undefined
										: kind.key === "fingers"
											? Number(to)
											: to,
							});
						}}
					/>
				) : null}
				{on ? (
					<ColorPick
						// (Tape is white, whatever the uniform.)
						unset={key === "tape" ? undefined : MATCH}
						value={on.color ?? (key === "tape" ? "white" : undefined)}
						unsetHex={drawn?.color}
						colors={colors}
						label={`${label} color`}
						onChange={(c) => {
							putOn({ ...on, color: c });
						}}
					/>
				) : null}
			</Row>
		);
	};

	// One of a few: `on`, the one he has on.
	const oneOf = <K extends "shorts" | "cut" | "sockTop">(
		key: K,
		id: string,
		names: Record<string, string>,
		on: string | undefined,
	) => (
		<Pick
			id={id}
			value={his[key] ?? on ?? ""}
			options={Object.entries(names)}
			onChange={(to) => {
				set(key, to as PlayerGear[K]);
			}}
		/>
	);

	// A pair of shoes: the ones he wears, and those he wears on the road, if
	// they are others.
	const putShoe = (key: "shoe" | "shoeRoad", to: GearShoe | undefined) => {
		const next: PlayerGear = { ...his };
		if (to) {
			next[key] = to;
		} else {
			delete next[key];
		}
		if (key === "shoe" && to && his.shoe?.art === his.shoeRoad?.art) {
			// (The same shoes on the road, in other colors: the new ones too.)
			delete next.shoeRoad;
		}
		// (A real shoe is cut as it is.)
		if (next.shoe?.art !== undefined && readShoe(next.shoe.art).cut) {
			delete next.cut;
		} else {
			next.cut ??= worn?.gear.cut ?? "mid";
		}
		put(next);
	};
	const shoes = (
		key: "shoe" | "shoeRoad",
		id: string,
		label: string,
		// What he is in with none of his own: his team's, or the same.
		none: string,
	) => {
		const pair = his[key];
		const art = pair?.art;
		const realId =
			art === undefined
				? undefined
				: Object.keys(realShoeList).find(
						(i) => wornShoe(realShoeList[i]!) === art,
					);
		const value =
			pair === undefined
				? "none"
				: art === undefined
					? "plain"
					: realId !== undefined
						? `real:${realId}`
						: "art";
		const { color, sole, stripe } = pair ??
			his.shoe ?? { color: "black", sole: "white", stripe: "team1" };
		return (
			<>
				<Row id={id} label={label}>
					<select
						id={id}
						className="form-select form-select-sm"
						value={value}
						onChange={(event) => {
							const to = event.target.value;
							if (to === "none") {
								putShoe(key, undefined);
							} else if (to === "plain") {
								putShoe(key, { color, sole, stripe });
							} else if (to.startsWith("real:")) {
								const shoe = realShoeList[to.slice(5)];
								if (shoe) {
									putShoe(key, { color, sole, stripe, art: wornShoe(shoe) });
								}
							}
						}}
					>
						{key === "shoeRoad" || pair === undefined ? (
							<option value="none">{none}</option>
						) : null}
						<option value="plain">No brand</option>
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
				{pair && (art === undefined || readShoe(art).paint) ? (
					<ShoeColors
						value={pair}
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
		// (Not said: the one the whole league wears that season, if it has one.)
		const league = realGear?.marks !== undefined;
		const brands = { ...realGear?.brands, ...his.brands };
		const marks = (piece ? [piece] : BRANDED_PIECES).map((x) =>
			brands[x] === undefined && !league ? null : brands[x],
		);
		const mark = marks[0];
		const same = marks.every((other) => other === mark);
		const value = !same
			? "mixed"
			: mark === undefined
				? "league"
				: (mark ?? "none");
		return (
			<Row key={id} id={id} label={piece ? BRANDED_NAMES[piece] : "All"}>
				<Pick
					id={id}
					value={value}
					options={[
						...(same ? [] : [["mixed", "Mixed"] as const]),
						...(league ? [["league", "League's"] as const] : []),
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
						const next = { ...his.brands };
						for (const x of piece ? [piece] : BRANDED_PIECES) {
							if (to === "league") {
								delete next[x];
							} else {
								next[x] = to === "none" ? null : to;
							}
						}
						set("brands", Object.keys(next).length > 0 ? next : undefined);
					}}
				/>
			</Row>
		);
	};

	const teeOn = his.tee ?? (his.tee === undefined && worn?.gear.tee);
	const stripes =
		his.sockStripes !== undefined
			? his.sockStripes
			: worn?.gear.sockStripes
				? {
						n: worn.gear.sockStripes.length === 3 ? (3 as const) : (2 as const),
					}
				: null;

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
						hurt={hurt}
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
									void copy(from);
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
						onClick={() => randomize()}
					>
						Random
					</button>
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

			<fieldset disabled={!worn}>
				{part === "upper" ? (
					<>
						<Row id="customize-player-gear-hand" label="Shooting hand">
							<Pick
								id="customize-player-gear-hand"
								value={hand}
								options={HANDS.map((h) => [h, HAND_NAMES[h]] as const)}
								onChange={(to) => {
									setHand(to as Hand);
								}}
							/>
						</Row>
						<Row
							id="customize-player-gear-sleeve"
							label="Arm sleeve"
							note={
								his.sleeve ? (
									<NotWorn worn={gearWorn("sleeve", season)} season={season} />
								) : null
							}
						>
							<Pick
								id="customize-player-gear-sleeve"
								value={sleeve?.arm ?? "none"}
								options={[["none", "None"], ...SLEEVE_ARMS]}
								onChange={(to) => {
									set(
										"sleeve",
										to === "none"
											? null
											: { length: "full", ...sleeve, arm: to as Sleeve["arm"] },
									);
								}}
							/>
							{sleeve ? (
								<>
									<Pick
										label="Arm sleeve length"
										value={sleeve.length}
										options={SLEEVE_LENGTHS}
										onChange={(to) => {
											set("sleeve", {
												...sleeve,
												length: to as Sleeve["length"],
											});
										}}
									/>
									<ColorPick
										unset={MATCH}
										value={sleeve.color}
										unsetHex={worn?.gear.sleeve?.color}
										colors={colors}
										label="Arm sleeve color"
										onChange={(c) => {
											const { color: _, ...rest } = sleeve;
											set("sleeve", { ...rest, ...(c ? { color: c } : {}) });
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
							note={
								his.tee ? (
									<NotWorn worn={gearWorn("tee", season)} season={season} />
								) : null
							}
						>
							<Pick
								id="customize-player-gear-tee"
								value={teeOn ? "worn" : "none"}
								options={[
									["none", "None"],
									["worn", "Worn"],
								]}
								onChange={(to) => {
									set("tee", to === "none" ? null : UNIFORM);
								}}
							/>
							{teeOn ? (
								<ColorPick
									unset={MATCH}
									value={his.tee && his.tee !== UNIFORM ? his.tee : undefined}
									unsetHex={worn?.gear.tee}
									colors={colors}
									label="Undershirt color"
									onChange={(c) => {
										set("tee", c ?? UNIFORM);
									}}
								/>
							) : null}
						</Row>
						<Row id="customize-player-gear-mask" label="Face mask">
							<Pick
								id="customize-player-gear-mask"
								value={maskOn ?? "none"}
								options={[
									["none", "None"],
									...MASK_KINDS.map(
										(kind) => [kind, MASK_NAMES[kind]] as const,
									),
								]}
								onChange={(to) => {
									set("mask", to === "none" ? false : (to as MaskKind));
								}}
							/>
						</Row>
						<Row id="customize-player-gear-goggles" label="Goggles">
							<Pick
								id="customize-player-gear-goggles"
								value={worn?.onFace === "goggles" ? "worn" : "none"}
								options={[
									["none", "None"],
									["worn", "Worn"],
								]}
								onChange={(to) => {
									set("goggles", to === "worn");
								}}
							/>
						</Row>
					</>
				) : part === "lower" ? (
					<>
						<Row
							id="customize-player-gear-shorts"
							label="Shorts"
							note={
								his.shorts ? (
									<NotWorn
										worn={shortsWorn(his.shorts, season)}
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
						{shoes("shoe", "customize-player-gear-shoes", "Shoes", "Team's")}
						{shoes(
							"shoeRoad",
							"customize-player-gear-shoes-road",
							"Road shoes",
							"Same",
						)}
						<Row
							id="customize-player-gear-cut"
							label="Shoe cut"
							note={
								his.cut ? (
									<NotWorn
										worn={shoeCutWorn(his.cut, season)}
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
						<Row id="customize-player-gear-sock-top" label="Socks">
							{oneOf(
								"sockTop",
								"customize-player-gear-sock-top",
								SOCK_NAMES,
								worn && nearestSock(worn.gear.sockTop),
							)}
							<ColorPick
								unset={MATCH}
								value={his.sock}
								unsetHex={worn?.gear.sock}
								colors={colors}
								label="Socks color"
								onChange={(c) => {
									set("sock", c);
								}}
							/>
						</Row>
						<Row
							id="customize-player-gear-sock-stripes"
							label="Sock stripes"
							note={
								his.sockStripes ? (
									<NotWorn worn={sockStripeShare(season) > 0} season={season} />
								) : null
							}
						>
							<SockStripesPick
								id="customize-player-gear-sock-stripes"
								value={stripes}
								colors={colors}
								worn={worn?.gear.sockStripes}
								onChange={(v) => {
									set("sockStripes", v);
								}}
							/>
						</Row>
						{sided("ankle", "customize-player-gear-ankle", "Ankle brace")}
					</>
				)}
			</fieldset>
			{footer}
		</GearLayout>
	);
};
