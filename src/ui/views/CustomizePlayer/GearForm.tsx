import type { FaceConfig } from "facesjs";
import {
	type ChangeEvent,
	lazy,
	Suspense,
	useMemo,
	useState,
	type ReactNode,
} from "react";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import {
	GEAR_ROLES,
	gearHex,
	type GearColor,
	type GearTeam,
	type GearRole,
	type GearSide,
	type Hand,
	KNEE_STYLES,
	type KneeStyle,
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
import type { RealShoe } from "../../../common/realShoes.ts";
import {
	CALF_SLEEVES_FROM,
	gearWorn,
	shoeCutWorn,
	sockStripeShare,
} from "../LiveGame/court3d/gearEra.ts";
import { shortsWorn } from "../LiveGame/court3d/shortsEra.ts";
import type { GearPose, GearView } from "../LiveGame/court3d/GearPreview.tsx";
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

// A color: one of his team's, black, white, or one of its own - or, where
// `auto` is given, his own (undefined).
export const ColorPick = ({
	id,
	value,
	onChange,
	colors,
	label,
	auto,
}: {
	id?: string;
	value: GearColor | undefined;
	onChange: (value: GearColor | undefined) => void;
	colors: [string, string, string];
	label: string;
	auto?: boolean;
}) => {
	const hex = value === undefined ? undefined : gearHex(value, colors);
	return (
		<span className="d-inline-flex align-items-center gap-1">
			{hex !== undefined ? (
				<span
					aria-hidden="true"
					className="border rounded-1 flex-shrink-0"
					style={{ background: hex, width: 18, height: 18 }}
				/>
			) : null}
			<select
				id={id}
				className="form-select form-select-sm"
				aria-label={id ? undefined : label}
				style={{ width: "auto" }}
				value={value === undefined ? "auto" : isRole(value) ? value : "custom"}
				onChange={(event) => {
					const v = event.target.value;
					onChange(
						v === "auto"
							? undefined
							: v === "custom"
								? ((hex ?? "#808080").toLowerCase() as GearColor)
								: (v as GearRole),
					);
				}}
			>
				{auto ? <option value="auto">Auto</option> : null}
				{GEAR_ROLES.map((role) => (
					<option key={role} value={role}>
						{ROLE_NAMES[role]}
					</option>
				))}
				<option value="custom">Custom</option>
			</select>
			{value === undefined || isRole(value) ? null : (
				<input
					type="color"
					className="form-control form-control-sm form-control-color"
					aria-label={`${label}, custom`}
					value={hex}
					onChange={(event) => {
						onChange(event.target.value.toLowerCase() as GearColor);
					}}
				/>
			)}
		</span>
	);
};

export const Row = ({
	id,
	label,
	children,
}: {
	id: string;
	label: string;
	children: ReactNode;
}) => (
	<div className="mb-2">
		<label className="form-label mb-1" htmlFor={id}>
			{label}
		</label>
		<div className="d-flex flex-wrap align-items-center gap-2">{children}</div>
	</div>
);

// A piece picked that nobody wore that season: it is shown as picked, and
// said to be out of its time.
const NotWorn = ({ worn, season }: { worn: boolean; season: number }) =>
	worn ? null : (
		<span className="text-body-secondary small">Not worn in {season}</span>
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
	three: "Three-quarter",
	knee: "To the knee",
	shorts: "Compression shorts",
};

const KNEE_NAMES: Record<KneeStyle, string> = {
	sleeve: "Sleeve",
	padded: "Padded",
	brace: "Hinged brace",
	pad: "Old knee pad",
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

const SOCK_NAMES: Record<SockHeight, string> = {
	low: "Low",
	crew: "Crew",
	mid: "Mid-calf",
	long: "Long",
	high: "To the knee",
};

// Stripes round the top of the socks: Auto (undefined), none (null), or two
// or three, in colors of their own or Auto.
export const SockStripesPick = ({
	id,
	value,
	colors,
	season,
	onChange,
}: {
	id: string;
	value: SockStripes | null | undefined;
	colors: [string, string, string];
	// (Said to be out of its time, if nobody's then had them.)
	season?: number;
	onChange: (value: SockStripes | null | undefined) => void;
}) => (
	<>
		<select
			id={id}
			className="form-select form-select-sm"
			style={{ width: "auto" }}
			value={value === null ? "none" : value ? String(value.n) : "auto"}
			onChange={(event) => {
				const to = event.target.value;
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
		>
			<option value="auto">Auto</option>
			<option value="none">None</option>
			<option value="2">Two</option>
			<option value="3">Three</option>
		</select>
		{value ? (
			<>
				<ColorPick
					auto
					value={value.color}
					colors={colors}
					label="Sock stripes color"
					onChange={(c) => {
						const { color: _, ...rest } = value;
						onChange({ ...rest, ...(c ? { color: c } : {}) });
					}}
				/>
				{value.n === 3 ? (
					<ColorPick
						auto
						value={value.middle}
						colors={colors}
						label="Middle stripe color"
						onChange={(c) => {
							const { middle: _, ...rest } = value;
							onChange({ ...rest, ...(c ? { middle: c } : {}) });
						}}
					/>
				) : null}
				{season !== undefined ? (
					<NotWorn worn={sockStripeShare(season) > 0} season={season} />
				) : null}
			</>
		) : null}
	</>
);

const CUT_NAMES: Record<ShoeCutPick, string> = {
	low: "Low",
	mid: "Mid",
	high: "High",
	canvas: "Canvas",
};

// "auto" (his own), "none", or the sides he wears it on.
const sideSelect = <T extends string>({
	id,
	value,
	options,
	onChange,
}: {
	id: string;
	value: T | "auto" | "none";
	options: readonly (readonly [T, string])[];
	onChange: (value: T | "auto" | "none") => void;
}) => (
	<select
		id={id}
		className="form-select form-select-sm"
		style={{ width: "auto" }}
		value={value}
		onChange={(event) => {
			onChange(event.target.value as T | "auto" | "none");
		}}
	>
		<option value="auto">Auto</option>
		<option value="none">None</option>
		{options.map(([option, text]) => (
			<option key={option} value={option}>
				{text}
			</option>
		))}
	</select>
);

export const GEAR_VIEWS = [
	["full", "Full"],
	["upper", "Top"],
	["lower", "Legs"],
	["feet", "Feet"],
] as const;
export const GEAR_POSES = [
	["stand", "Stand"],
	["shoot", "Shoot"],
	["defend", "Defend"],
] as const;

const ARMS = [
	["R", "Right arm"],
	["L", "Left arm"],
	["RL", "Both arms"],
] as const;
const LEGS = [
	["R", "Right leg"],
	["L", "Left leg"],
	["RL", "Both legs"],
] as const;
const HANDS = [
	["R", "Right hand"],
	["L", "Left hand"],
	["RL", "Both hands"],
] as const;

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
	copyFrom,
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
	// Whose gear his can be copied from: the players with picks of their own.
	copyFrom?: { pid: number; name: string; gear: PlayerGear }[];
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
	const [view, setView] = useState<GearView>("full");
	const [pose, setPose] = useState<GearPose>("stand");
	const colors = gearTeam?.colors ?? DEFAULT_TEAM_COLORS;
	const picks = gear ?? {};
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
	const sleeve = picks.sleeve;
	const sleeveColor = sleeve?.color;
	const sided = (
		key: "wrist" | "tights" | "knee" | "calf" | "elbow" | "ankle" | "tape",
		which: "arms" | "legs" | "hands",
		id: string,
		label: string,
		options: typeof ARMS | typeof LEGS | typeof HANDS,
		// Whether anybody wore it the season shown.
		worn = true,
	) => {
		const v = picks[key];
		const color = v?.color;
		const at: GearSide | "auto" | "none" =
			v === null
				? "none"
				: v === undefined
					? "auto"
					: "arms" in v
						? v.arms
						: "legs" in v
							? v.legs
							: v.hands;
		return (
			<Row id={id} label={label}>
				{sideSelect({
					id,
					value: at,
					options,
					onChange: (to) => {
						if (to === "auto" || to === "none") {
							set(key, to === "none" ? null : "auto");
						} else {
							set(key, {
								[which]: to,
								...(color ? { color } : {}),
							} as PlayerGear[typeof key]);
						}
					},
				})}
				{v && key === "tights" && "legs" in v ? (
					<select
						className="form-select form-select-sm"
						aria-label="Tights length"
						style={{ width: "auto" }}
						value={(v as { length?: TightsLength }).length ?? "full"}
						onChange={(event) => {
							const to = event.target.value as TightsLength;
							const { length: _, ...rest } = v as { length?: TightsLength };
							set("tights", {
								...rest,
								...(to === "full" ? {} : { length: to }),
							} as PlayerGear["tights"]);
						}}
					>
						{TIGHTS_LENGTHS.map((length) => (
							<option key={length} value={length}>
								{TIGHTS_NAMES[length]}
							</option>
						))}
					</select>
				) : null}
				{v && key === "wrist" && "arms" in v ? (
					<select
						className="form-select form-select-sm"
						aria-label="Wristband width"
						style={{ width: "auto" }}
						value={(v as { width?: WristWidth }).width ?? "wide"}
						onChange={(event) => {
							const to = event.target.value as WristWidth;
							const { width: _, ...rest } = v as { width?: WristWidth };
							set("wrist", {
								...rest,
								...(to === "wide" ? {} : { width: to }),
							} as PlayerGear["wrist"]);
						}}
					>
						{WRIST_WIDTHS.map((width) => (
							<option key={width} value={width}>
								{WRIST_NAMES[width]}
							</option>
						))}
					</select>
				) : null}
				{v && key === "knee" && "legs" in v ? (
					<select
						className="form-select form-select-sm"
						aria-label="Knee style"
						style={{ width: "auto" }}
						value={(v as { style?: KneeStyle }).style ?? "sleeve"}
						onChange={(event) => {
							const to = event.target.value as KneeStyle;
							const { style: _, ...rest } = v as { style?: KneeStyle };
							set("knee", {
								...rest,
								...(to === "sleeve" ? {} : { style: to }),
							} as PlayerGear["knee"]);
						}}
					>
						{KNEE_STYLES.map((style) => (
							<option key={style} value={style}>
								{KNEE_NAMES[style]}
							</option>
						))}
					</select>
				) : null}
				{v && key === "tape" && "hands" in v ? (
					<select
						className="form-select form-select-sm"
						aria-label="Fingers taped"
						style={{ width: "auto" }}
						value={String(v.fingers ?? "auto")}
						onChange={(event) => {
							const to = event.target.value;
							const { fingers: _, ...rest } = v;
							set("tape", {
								...rest,
								...(to === "auto" ? {} : { fingers: Number(to) }),
							});
						}}
					>
						<option value="auto">Auto</option>
						{TAPED_NAMES.map(([fingers, text]) => (
							<option key={fingers} value={fingers}>
								{text}
							</option>
						))}
					</select>
				) : null}
				{v ? (
					<ColorPick
						auto
						value={color}
						colors={colors}
						label={`${label} color`}
						onChange={(c) => {
							const { color: _, ...rest } = v as { color?: string };
							set(key, {
								...rest,
								...(c ? { color: c } : {}),
							} as PlayerGear[typeof key]);
						}}
					/>
				) : null}
				{v ? <NotWorn worn={worn} season={season} /> : null}
			</Row>
		);
	};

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
						(i) => realShoeList[i]!.picture === art,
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
				<Row id={id} label={label}>
					<select
						id={id}
						className="form-select form-select-sm"
						style={{ width: "auto", maxWidth: "100%" }}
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
									set(key, {
										color: "white",
										sole: "white",
										stripe: "black",
										art: shoe.picture,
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
				{pick && art === undefined ? (
					<div className="d-flex flex-wrap gap-3 mb-2">
						{(
							[
								["color", "Upper"],
								["sole", "Sole"],
								["stripe", "Stripe"],
							] as const
						).map(([part, text]) => (
							<span
								key={part}
								className="d-inline-flex align-items-center gap-1"
							>
								<span className="text-body-secondary small">{text}</span>
								<ColorPick
									value={pick[part]}
									colors={colors}
									label={`${label} ${text.toLowerCase()} color`}
									onChange={(c) => {
										set(key, { ...pick, [part]: c ?? pick[part] });
									}}
								/>
							</span>
						))}
					</div>
				) : null}
			</>
		);
	};

	return (
		<div className="d-flex flex-wrap gap-3 mb-3">
			<div className="d-flex flex-column gap-2" style={{ width: size.width }}>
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
						view={view}
						pose={pose}
						width={size.width}
						height={size.height}
					/>
				</Suspense>
				<Toggle
					label="Uniform"
					options={[
						["home", "Home"],
						["away", "Road"],
					]}
					value={side}
					onChange={setSide}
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
				<Toggle
					label="View"
					options={GEAR_VIEWS}
					value={view}
					onChange={setView}
				/>
				<Toggle
					label="Pose"
					options={GEAR_POSES}
					value={pose}
					onChange={setPose}
				/>
			</div>

			<div style={{ flex: "1 1 240px", minWidth: 0 }}>
				<Row id="customize-player-gear-hand" label="Shooting hand">
					<select
						id="customize-player-gear-hand"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={picks.hand ?? "auto"}
						onChange={(event) => {
							const to = event.target.value;
							set("hand", to === "auto" ? "auto" : (to as Hand));
						}}
					>
						<option value="auto">
							{autoHand ? `Auto (${HAND_NAMES[autoHand]})` : "Auto"}
						</option>
						<option value="R">{HAND_NAMES.R}</option>
						<option value="L">{HAND_NAMES.L}</option>
					</select>
				</Row>
				<Row id="customize-player-gear-sleeve" label="Arm sleeve">
					<select
						id="customize-player-gear-sleeve"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={
							sleeve === null
								? "none"
								: sleeve === undefined
									? "auto"
									: sleeve.arm
						}
						onChange={(event) => {
							const to = event.target.value;
							if (to === "auto") {
								set("sleeve", "auto");
							} else if (to === "none") {
								set("sleeve", null);
							} else {
								set("sleeve", {
									arm: to as "shoot" | "other" | "both",
									length: sleeve?.length ?? "full",
									...(sleeveColor ? { color: sleeveColor } : {}),
								});
							}
						}}
					>
						<option value="auto">Auto</option>
						<option value="none">None</option>
						<option value="shoot">Shooting arm</option>
						<option value="other">Other arm</option>
						<option value="both">Both arms</option>
					</select>
					{sleeve ? (
						<>
							<select
								className="form-select form-select-sm"
								aria-label="Arm sleeve length"
								style={{ width: "auto" }}
								value={sleeve.length}
								onChange={(event) => {
									set("sleeve", {
										...sleeve,
										length: event.target.value as "full" | "forearm" | "upper",
									});
								}}
							>
								<option value="full">Full</option>
								<option value="forearm">Forearm</option>
								<option value="upper">Upper arm</option>
							</select>
							<ColorPick
								auto
								value={sleeveColor}
								colors={colors}
								label="Arm sleeve color"
								onChange={(c) => {
									const { color: _, ...rest } = sleeve;
									set("sleeve", { ...rest, ...(c ? { color: c } : {}) });
								}}
							/>
							<NotWorn worn={gearWorn("sleeve", season)} season={season} />
						</>
					) : null}
				</Row>

				{sided(
					"wrist",
					"arms",
					"customize-player-gear-wrist",
					"Wristband",
					ARMS,
					gearWorn("wrist", season),
				)}
				{sided(
					"elbow",
					"arms",
					"customize-player-gear-elbow",
					"Elbow pad",
					ARMS,
				)}
				{sided(
					"tape",
					"hands",
					"customize-player-gear-tape",
					"Finger tape",
					HANDS,
				)}
				<Row id="customize-player-gear-tee" label="Undershirt">
					<select
						id="customize-player-gear-tee"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={
							picks.tee === null
								? "none"
								: picks.tee === undefined
									? "auto"
									: "worn"
						}
						onChange={(event) => {
							const to = event.target.value;
							set(
								"tee",
								to === "auto" ? "auto" : to === "none" ? null : "white",
							);
						}}
					>
						<option value="auto">Auto</option>
						<option value="none">None</option>
						<option value="worn">Worn</option>
					</select>
					{picks.tee ? (
						<>
							<ColorPick
								value={picks.tee}
								colors={colors}
								label="Undershirt color"
								onChange={(c) => {
									set("tee", c ?? "white");
								}}
							/>
							<NotWorn worn={gearWorn("tee", season)} season={season} />
						</>
					) : null}
				</Row>
				<Row id="customize-player-gear-shorts" label="Shorts">
					<select
						id="customize-player-gear-shorts"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={picks.shorts ?? "auto"}
						onChange={(event) => {
							const to = event.target.value;
							set("shorts", to === "auto" ? "auto" : (to as ShortsLength));
						}}
					>
						<option value="auto">Auto</option>
						{Object.entries(SHORTS_NAMES).map(([length, text]) => (
							<option key={length} value={length}>
								{text}
							</option>
						))}
					</select>
					{picks.shorts ? (
						<NotWorn worn={shortsWorn(picks.shorts, season)} season={season} />
					) : null}
				</Row>
				{sided(
					"tights",
					"legs",
					"customize-player-gear-tights",
					"Tights",
					LEGS,
					gearWorn("tights", season),
				)}
				{sided(
					"knee",
					"legs",
					"customize-player-gear-knee",
					"Knee sleeve",
					LEGS,
					gearWorn("knee", season),
				)}
				{sided(
					"calf",
					"legs",
					"customize-player-gear-calf",
					"Calf sleeve",
					LEGS,
					season >= CALF_SLEEVES_FROM,
				)}

				<Row id="customize-player-gear-socks" label="Socks">
					<ColorPick
						id="customize-player-gear-socks"
						auto
						value={picks.sock}
						colors={colors}
						label="Socks"
						onChange={(c) => {
							set("sock", c ?? "auto");
						}}
					/>
				</Row>
				<Row id="customize-player-gear-sock-top" label="Sock height">
					<select
						id="customize-player-gear-sock-top"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={picks.sockTop ?? "auto"}
						onChange={(event) => {
							const to = event.target.value;
							set("sockTop", to === "auto" ? "auto" : (to as SockHeight));
						}}
					>
						<option value="auto">Auto</option>
						{Object.entries(SOCK_NAMES).map(([height, text]) => (
							<option key={height} value={height}>
								{text}
							</option>
						))}
					</select>
				</Row>
				<Row id="customize-player-gear-sock-stripes" label="Sock stripes">
					<SockStripesPick
						id="customize-player-gear-sock-stripes"
						value={picks.sockStripes}
						colors={colors}
						season={season}
						onChange={(v) => {
							set("sockStripes", v === undefined ? "auto" : v);
						}}
					/>
				</Row>
				{sided(
					"ankle",
					"legs",
					"customize-player-gear-ankle",
					"Ankle brace",
					LEGS,
				)}

				{shoes("shoe", "customize-player-gear-shoes", "Shoes", "Auto")}
				{shoes(
					"shoeRoad",
					"customize-player-gear-shoes-road",
					"Road shoes",
					"Same",
				)}
				<Row id="customize-player-gear-cut" label="Shoe cut">
					<select
						id="customize-player-gear-cut"
						className="form-select form-select-sm"
						style={{ width: "auto" }}
						value={picks.cut ?? "auto"}
						onChange={(event) => {
							const to = event.target.value;
							set("cut", to === "auto" ? "auto" : (to as ShoeCutPick));
						}}
					>
						<option value="auto">Auto</option>
						{Object.entries(CUT_NAMES).map(([cut, text]) => (
							<option key={cut} value={cut}>
								{text}
							</option>
						))}
					</select>
					{picks.cut ? (
						<NotWorn worn={shoeCutWorn(picks.cut, season)} season={season} />
					) : null}
				</Row>

				<div className="d-flex flex-wrap gap-2 mt-1">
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
					{copyFrom && copyFrom.length > 0 ? (
						<select
							className="form-select form-select-sm"
							aria-label="Copy gear from"
							style={{ width: "auto", maxWidth: "100%" }}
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
				</div>
			</div>
		</div>
	);
};
