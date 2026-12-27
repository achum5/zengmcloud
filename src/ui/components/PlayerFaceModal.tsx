import {
	useDeferredValue,
	useMemo,
	useState,
	type ComponentProps,
} from "react";
import type { FaceConfig, Overrides } from "facesjs";
import { dialRanges, generate, svgsIndex, withoutRetired } from "facesjs";
import clsx from "clsx";
import { Face } from "./Face.tsx";
import { Modal } from "./Modal.tsx";
import { PlayerPicture } from "./PlayerPicture.tsx";
import { toWorker } from "../util/toWorker.ts";
import { showNotification } from "../util/showNotification.ts";
import { updatePlayerFaceData } from "../util/playerFaces.ts";
import { FACE_CROPS, FULL_FACE } from "../../common/faceCrops.ts";
import { FACE_FROM_PHOTO_PROMPT } from "../../common/faceFromPhotoPrompt.ts";
import { parseFaceJson } from "../../common/repairFaceJson.ts";

// `jersey` and `teamColors` have no controls on purpose: the game overrides
// both with the player's team on the way to the screen, so editing them would
// change the stored config and nothing visible. They stay in the JSON untouched.
//
// facesjs's own generation ranges (numberRanges in generate.ts), which aren't
// exported. head.shave is the exception - facesjs tops its random shadow out at
// 0.2, but the useful range for matching a photo runs well past that.
const RANGES = {
	fatness: [0, 1, 0.01],
	"body.size": [0.8, 1.05, 0.01],
	"ear.size": [0.5, 1.5, 0.01],
	"eye.angle": [-10, 15, 1],
	"eyebrow.angle": [-15, 20, 1],
	"head.shave": [0, 1, 0.05],
	"nose.size": [0.5, 1.25, 0.01],
	"smileLine.size": [0.25, 2.25, 0.05],
	"head.jaw": [...dialRanges["head.jaw"], 0.01],
	"head.chin": [...dialRanges["head.chin"], 1],
	"ear.y": [-20, 20, 1],
	"hair.hairline": [...dialRanges["hair.hairline"], 1],
	"hair.volume": [...dialRanges["hair.volume"], 1],
	"facialHair.length": [...dialRanges["facialHair.length"], 1],
	"eye.size": [0.75, 1.3, 0.01],
	"eye.width": [0.75, 1.25, 0.01],
	"eye.height": [0.7, 1.3, 0.01],
	"eye.x": [-14, 14, 1],
	"eye.y": [-12, 12, 1],
	"eyebrow.width": [0.7, 1.3, 0.01],
	"eyebrow.height": [0.5, 1.7, 0.01],
	"eyebrow.x": [-14, 14, 1],
	"eyebrow.y": [-12, 12, 1],
	"nose.width": [0.7, 1.4, 0.01],
	"nose.height": [0.75, 1.3, 0.01],
	"nose.y": [-12, 12, 1],
	"mouth.size": [0.75, 1.3, 0.01],
	"mouth.width": [0.7, 1.3, 0.01],
	"mouth.height": [0.6, 1.6, 0.01],
	"mouth.y": [-10, 12, 1],
} satisfies Record<string, [number, number, number]>;

// What a slider reads when the face doesn't have it, and what it takes away
// again when it's back there - so a face nobody has touched stays as it was.
// (The rest of RANGES is on every face.)
const NORMAL: Partial<Record<keyof typeof RANGES, number>> = {
	"head.jaw": 1,
	"head.chin": 0,
	"ear.y": 0,
	"hair.hairline": 0,
	"hair.volume": 0,
	"facialHair.length": 0,
	"eye.size": 1,
	"eye.width": 1,
	"eye.height": 1,
	"eye.x": 0,
	"eye.y": 0,
	"eyebrow.width": 1,
	"eyebrow.height": 1,
	"eyebrow.x": 0,
	"eyebrow.y": 0,
	"nose.width": 1,
	"nose.height": 1,
	"nose.y": 0,
	"mouth.size": 1,
	"mouth.width": 1,
	"mouth.height": 1,
	"mouth.y": 0,
};

// facesjs's own palette anchors, same list the photo-conversion prompt hands the
// model (tools/faceFromPhoto/PROMPT.md). Start from the nearest one and nudge.
const SKIN_COLORS = [
	"#f2d6cb",
	"#ddb7a0",
	"#fedac7",
	"#f0c5a3",
	"#eab687",
	"#bb876f",
	"#aa816f",
	"#a67358",
	"#ad6453",
	"#74453d",
	"#6e4030",
	"#5a3325",
];

const HAIR_COLORS = [
	"#272421",
	"#0f0902",
	"#1c1008",
	"#3d2314",
	"#2c1608",
	"#5a3825",
	"#cc9966",
	"#b55239",
	"#e9c67b",
	"#d7bf91",
	"#9a9a9a",
	"#c8c8c8",
	"#e8e8e8",
];

// Female ids are a separate art set; this is a basketball league of men.
const idsFor = (slot: string) =>
	((svgsIndex as Record<string, readonly string[]>)[slot] ?? []).filter(
		(id) => !id.startsWith("female"),
	);

// Long hair is two drawings of the same name, one in front of his head and one
// behind it: picking the one picks the other, and picking another cut puts the
// one behind away again. A cut with none behind it leaves whatever is there.
const withPart = (face: FaceConfig, slot: string, id: string): FaceConfig => {
	const next: Record<string, any> = {
		...face,
		[slot]: { ...(face as any)[slot], id },
	};
	if (slot === "hair") {
		const behind = idsFor("hairBg");
		if (behind.includes(id)) {
			next.hairBg = { ...face.hairBg, id };
		} else if (face.hairBg && face.hairBg.id === face.hair?.id) {
			next.hairBg = { ...face.hairBg, id: "none" };
		}
	}
	return next as FaceConfig;
};

// head.shave is an rgba string, but the only part that ever varies is the alpha
// - it's a five o'clock shadow dial, not a color.
const shaveAlpha = (shave: string | undefined) => {
	const match = /rgba\((?:0,\s*){3}([\d.]+)\)/.exec(shave ?? "");
	return match ? Number.parseFloat(match[1]!) : 0;
};

const Slider = ({
	label,
	max,
	min,
	onChange,
	onReset,
	step,
	value,
}: {
	label: string;
	max: number;
	min: number;
	onChange: (value: number) => void;
	onReset?: () => void;
	step: number;
	value: number;
}) => (
	<label className="d-block mb-2">
		<div className="d-flex text-body-secondary small">
			<span>{label}</span>
			{onReset ? (
				<button
					className="btn btn-link btn-xs p-0 ms-2"
					onClick={onReset}
					type="button"
				>
					Reset
				</button>
			) : null}
			<span className="ms-auto font-monospace">{value}</span>
		</div>
		<input
			className="form-range"
			max={max}
			min={min}
			onChange={(event) => {
				onChange(Number.parseFloat(event.target.value));
			}}
			step={step}
			type="range"
			value={value}
		/>
	</label>
);

// The face draws at a fixed 400x600 viewBox, so a crop is a window onto a
// scaled-up copy of the whole thing: blow the face up by `scale`, shift it so
// the feature lands at the origin, and clip to the feature's size.
const THUMB_HEIGHT = 74;

const Thumb = ({
	crop,
	face,
	overrides,
}: {
	crop: [number, number, number, number];
	face: FaceConfig;
	overrides: Overrides | undefined;
}) => {
	const [x, y, w, h] = crop;
	const scale = THUMB_HEIGHT / h;

	return (
		<div
			className="overflow-hidden position-relative"
			style={{ height: THUMB_HEIGHT, width: Math.round(w * scale) }}
		>
			<Face
				face={face}
				ignoreDisplayErrors
				// Only the thumbnails scrolled into view are drawn - facesjs watches
				// each one with an IntersectionObserver, and the gallery is its own
				// scroll box, so a slot with 80 options costs about a screenful.
				lazy
				overrides={overrides}
				style={{
					height: 600 * scale,
					left: -x * scale,
					position: "absolute",
					top: -y * scale,
					width: 400 * scale,
				}}
			/>
		</div>
	);
};

// Every option for one slot, drawn on THIS player and cropped to the feature,
// so picking a nose is a matter of looking at noses rather than reading
// "nose11" and guessing.
const Gallery = ({
	base,
	colors,
	jersey,
	onPick,
	slot,
	value,
}: {
	base: FaceConfig;
	colors: [string, string, string] | undefined;
	jersey: string | undefined;
	onPick: (id: string) => void;
	slot: string;
	value: string;
}) => {
	const crop = FACE_CROPS[slot] ?? FULL_FACE;

	// facesjs redraws a face whenever either object's identity changes, so both
	// have to be stable across renders or every keystroke repaints the strip.
	const rest = JSON.stringify({
		...base,
		[slot]: { ...(base as any)[slot], id: undefined },
	});
	const faces = useMemo(
		() =>
			idsFor(slot).map((id) => ({
				id,
				face: withPart(base, slot, id),
			})),
		// `rest` stands in for `base`: the id being varied is overwritten per
		// option anyway, so a change to it must not rebuild the whole strip.
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[slot, rest],
	);
	const overrides = useMemo(
		() =>
			colors || jersey
				? {
						...(colors ? { teamColors: colors } : {}),
						...(jersey ? { jersey: { id: jersey } } : {}),
					}
				: undefined,
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[colors?.[0], colors?.[1], colors?.[2], jersey],
	);

	return (
		<div
			className="d-flex flex-wrap gap-1 overflow-auto small-scrollbar border rounded p-1 mb-2"
			style={{ maxHeight: 260 }}
		>
			{faces.map((option) => (
				<button
					className={clsx(
						"btn btn-sm p-0 border",
						option.id === value && "border-primary border-2",
					)}
					key={option.id}
					onClick={() => {
						onPick(option.id);
					}}
					title={option.id}
					type="button"
				>
					<Thumb crop={crop} face={option.face} overrides={overrides} />
				</button>
			))}
		</div>
	);
};

const Picker = ({
	base,
	colors,
	jersey,
	label,
	onChange,
	onToggle,
	open,
	slot,
	value,
}: {
	base: FaceConfig | undefined;
	colors: [string, string, string] | undefined;
	jersey: string | undefined;
	label: string;
	onChange: (id: string) => void;
	onToggle: () => void;
	open: boolean;
	slot: string;
	value: string;
}) => (
	<div className="mb-2">
		<div className="text-body-secondary small">{label}</div>
		<div className="d-flex gap-1">
			<select
				className="form-select form-select-sm"
				onChange={(event) => {
					onChange(event.target.value);
				}}
				value={value}
			>
				{/* A saved config can name an id this build of faces.js doesn't have.
				    Keep it selectable rather than silently snapping to the first option. */}
				{idsFor(slot).includes(value) ? null : (
					<option value={value}>{value}</option>
				)}
				{idsFor(slot).map((id) => (
					<option key={id} value={id}>
						{id}
					</option>
				))}
			</select>
			<button
				aria-expanded={open}
				className={clsx(
					"btn btn-sm flex-shrink-0",
					open ? "btn-primary" : "btn-light-bordered",
				)}
				disabled={!base}
				onClick={onToggle}
				title={`Show every ${label.toLowerCase()}`}
				type="button"
			>
				<span className="glyphicon glyphicon-th" />
			</button>
		</div>
		{open && base ? (
			<Gallery
				base={base}
				colors={colors}
				jersey={jersey}
				onPick={onChange}
				slot={slot}
				value={value}
			/>
		) : null}
	</div>
);

const Color = ({
	label,
	onChange,
	onReset,
	presets,
	value,
}: {
	label: string;
	onChange: (color: string) => void;
	onReset?: () => void;
	presets: string[];
	value: string;
}) => (
	<div className="mb-2">
		<div className="d-flex text-body-secondary small">
			{label}
			{onReset ? (
				<button
					className="btn btn-link btn-xs p-0 ms-2"
					onClick={onReset}
					type="button"
				>
					Reset
				</button>
			) : null}
		</div>
		<div className="d-flex gap-2">
			<input
				className="form-control form-control-color"
				onChange={(event) => {
					onChange(event.target.value);
				}}
				type="color"
				value={value}
			/>
			<input
				className="form-control form-control-sm font-monospace"
				onChange={(event) => {
					onChange(event.target.value);
				}}
				type="text"
				value={value}
			/>
		</div>
		<div className="d-flex flex-wrap gap-1 mt-1">
			{presets.map((preset) => (
				<button
					className={clsx(
						"btn btn-sm p-0 border",
						preset.toLowerCase() === value.toLowerCase() &&
							"border-primary border-2",
					)}
					key={preset}
					onClick={() => {
						onChange(preset);
					}}
					style={{ backgroundColor: preset, height: 22, width: 22 }}
					title={preset}
					type="button"
				/>
			))}
		</div>
	</div>
);

const Check = ({
	label,
	onChange,
	value,
}: {
	label: string;
	onChange: (value: boolean) => void;
	value: boolean;
}) => (
	<div className="form-check mb-2">
		<input
			checked={value}
			className="form-check-input"
			id={`face-check-${label}`}
			onChange={(event) => {
				onChange(event.target.checked);
			}}
			type="checkbox"
		/>
		<label className="form-check-label small" htmlFor={`face-check-${label}`}>
			{label}
		</label>
	</div>
);

const TABS = [
	"Head",
	"Hair",
	"Beard",
	"Eyes",
	"Nose",
	"Mouth",
	"Other",
] as const;

// The editing half of the face editor - the JSON box with its Paste button,
// and a control for every slot writing back into that same text. Shared by the
// single-player modal and the face converter's review screen.
export const FaceEditorControls = ({
	colors,
	jersey,
	setText,
	text,
}: {
	colors: [string, string, string] | undefined;
	jersey: string | undefined;
	setText: (text: string) => void;
	text: string;
}) => {
	const [openSlot, setOpenSlot] = useState<string>();
	const [tab, setTab] = useState<(typeof TABS)[number]>("Head");

	// Repairs the handful of things a chat AI reliably gets wrong (a value
	// wrapped across two lines, curly quotes, a markdown fence, a trailing
	// comma). The error is only shown when even the repaired text isn't JSON,
	// because the rest the user can't act on and shouldn't have to.
	const face = parseFaceJson(text) as FaceConfig | undefined;
	const parseError =
		face === undefined && text.trim() !== ""
			? "This isn't a faces.js config — paste the JSON object the prompt asks for."
			: undefined;

	// Redrawing a whole strip of thumbnails costs real time, so let it lag a
	// slider drag rather than stall it. The live preview above is never deferred.
	const deferredText = useDeferredValue(text);
	const galleryBase = useMemo(
		() => parseFaceJson(deferredText) as FaceConfig | undefined,
		[deferredText],
	);

	// A control edit reads the current object, changes one field and writes the
	// whole thing back out, so the textarea stays formatted and in sync.
	const write = (next: object) => {
		setText(JSON.stringify(next, undefined, 2));
	};
	const set = (path: string, value: unknown) => {
		if (!face) {
			return;
		}
		const next: Record<string, any> = { ...face };
		const [slot, field] = path.split(".");
		if (field === undefined) {
			next[slot!] = value;
		} else {
			next[slot!] = { ...next[slot!], [field]: value };
			if (value === undefined) {
				delete next[slot!][field];
			}
		}
		write(next);
	};

	const slider = (path: keyof typeof RANGES, label: string) => {
		const [slot, field] = path.split(".");
		const current =
			field === undefined
				? (face as any)?.[slot!]
				: (face as any)?.[slot!]?.[field];
		const [min, max, step] = RANGES[path];
		const normal = NORMAL[path];
		// Down the drawing is y: turned over, so further right is further up.
		const over = field === "y" ? -1 : 1;
		const value = typeof current === "number" ? current : (normal ?? min);
		return (
			<Slider
				label={label}
				max={over === 1 ? max : -min}
				min={over === 1 ? min : -max}
				onChange={(value) => {
					const to = value === 0 ? 0 : value * over;
					set(path, to === normal ? undefined : to);
				}}
				onReset={
					normal !== undefined && value !== normal
						? () => {
								set(path, undefined);
							}
						: undefined
				}
				step={step}
				value={value === 0 ? 0 : value * over}
			/>
		);
	};

	// His beard's or his brows' own color: his hair's, till it's given one.
	const ownColor = (path: string, label: string) => {
		const own = (face as any)?.[path.split(".")[0]!]?.color;
		return (
			<Color
				label={label}
				onChange={(color) => {
					set(path, color);
				}}
				onReset={
					own
						? () => {
								set(path, undefined);
							}
						: undefined
				}
				presets={HAIR_COLORS}
				value={own ?? (face as any)?.hair?.color ?? "#272421"}
			/>
		);
	};

	// One gallery open at a time: they're tall, and two of them push the live
	// preview off screen.
	const picker = (slot: string, label: string) => (
		<Picker
			base={galleryBase}
			colors={colors}
			jersey={jersey}
			label={label}
			onChange={(id) => {
				if (face) {
					write(withPart(face, slot, id));
				}
			}}
			onToggle={() => {
				setOpenSlot((previous) => (previous === slot ? undefined : slot));
			}}
			open={openSlot === slot}
			slot={slot}
			value={(face as any)?.[slot]?.id ?? "none"}
		/>
	);

	return (
		<>
			<div className="d-flex mb-1">
				<button
					className="btn btn-light-bordered btn-sm ms-auto"
					onClick={async () => {
						let clipboardText;
						try {
							clipboardText = await navigator.clipboard.readText();
						} catch {
							showNotification({
								type: "error",
								text: "Couldn't read the clipboard.",
							});
							return;
						}
						// Repair what can be repaired and reformat it so it reads
						// like the rest of the editor's output. A paste that isn't a
						// config at all goes in as-is, so what's on screen is what
						// was actually on the clipboard.
						const parsed = parseFaceJson(clipboardText);
						setText(
							parsed === undefined
								? clipboardText
								: JSON.stringify(parsed, undefined, 2),
						);
					}}
					type="button"
				>
					Paste
				</button>
			</div>
			<textarea
				className="form-control font-monospace"
				onChange={(event) => {
					setText(event.target.value);
				}}
				rows={4}
				spellCheck={false}
				style={{ fontSize: "0.8rem" }}
				value={text}
			/>
			{parseError ? (
				<div className="text-danger small mt-1">{parseError}</div>
			) : null}

			<ul className="nav nav-tabs flex-nowrap overflow-auto small-scrollbar mt-3 mb-2">
				{TABS.map((name) => (
					<li className="nav-item" key={name}>
						<button
							className={clsx(
								"nav-link px-1 px-sm-3",
								tab === name && "active",
							)}
							onClick={() => {
								setTab(name);
								setOpenSlot(undefined);
							}}
							type="button"
						>
							{name}
						</button>
					</li>
				))}
			</ul>
			{tab === "Head" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("head", "Head")}
						<Color
							label="Skin"
							onChange={(color) => {
								set("body.color", color);
							}}
							presets={SKIN_COLORS}
							value={(face as any)?.body?.color ?? "#f2d6cb"}
						/>
						{slider("fatness", "Fatness")}
						{slider("head.jaw", "Jaw width")}
						{slider("head.chin", "Chin length")}
					</div>
					<div className="col-12 col-lg-6">
						{picker("ear", "Ears")}
						{slider("ear.size", "Ear size")}
						{slider("ear.y", "Ear position")}
						{picker("body", "Body")}
						{slider("body.size", "Body size")}
					</div>
				</div>
			) : null}
			{tab === "Hair" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("hair", "Hair")}
						{picker("hairBg", "Hair behind head")}
						<Color
							label="Hair color"
							onChange={(color) => {
								set("hair.color", color);
							}}
							presets={HAIR_COLORS}
							value={(face as any)?.hair?.color ?? "#272421"}
						/>
					</div>
					<div className="col-12 col-lg-6">
						{slider("hair.hairline", "Hairline")}
						{slider("hair.volume", "Volume")}
						<Check
							label="Flip hair"
							onChange={(value) => {
								set("hair.flip", value);
							}}
							value={!!(face as any)?.hair?.flip}
						/>
					</div>
				</div>
			) : null}
			{tab === "Beard" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("facialHair", "Facial hair")}
						{ownColor("facialHair.color", "Beard color")}
					</div>
					<div className="col-12 col-lg-6">
						{slider("facialHair.length", "Length")}
						<Slider
							label="Stubble"
							max={RANGES["head.shave"][1]}
							min={RANGES["head.shave"][0]}
							onChange={(value) => {
								set("head.shave", `rgba(0,0,0,${value})`);
							}}
							step={RANGES["head.shave"][2]}
							value={shaveAlpha((face as any)?.head?.shave)}
						/>
					</div>
				</div>
			) : null}
			{tab === "Eyes" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("eye", "Eyes")}
						{slider("eye.size", "Eye size")}
						{slider("eye.width", "Eye width")}
						{slider("eye.height", "Eye openness")}
						{slider("eye.x", "Eye spacing")}
						{slider("eye.y", "Eye position")}
						{slider("eye.angle", "Eye angle")}
					</div>
					<div className="col-12 col-lg-6">
						{picker("eyebrow", "Eyebrows")}
						{ownColor("eyebrow.color", "Eyebrow color")}
						{slider("eyebrow.height", "Eyebrow thickness")}
						{slider("eyebrow.width", "Eyebrow width")}
						{slider("eyebrow.x", "Eyebrow spacing")}
						{slider("eyebrow.y", "Eyebrow position")}
						{slider("eyebrow.angle", "Eyebrow angle")}
					</div>
				</div>
			) : null}
			{tab === "Nose" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("nose", "Nose")}
						{slider("nose.size", "Nose size")}
						<Check
							label="Flip nose"
							onChange={(value) => {
								set("nose.flip", value);
							}}
							value={!!(face as any)?.nose?.flip}
						/>
					</div>
					<div className="col-12 col-lg-6">
						{slider("nose.width", "Nose width")}
						{slider("nose.height", "Nose length")}
						{slider("nose.y", "Nose position")}
					</div>
				</div>
			) : null}
			{tab === "Mouth" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("mouth", "Mouth")}
						{slider("mouth.size", "Mouth size")}
						<Check
							label="Flip mouth"
							onChange={(value) => {
								set("mouth.flip", value);
							}}
							value={!!(face as any)?.mouth?.flip}
						/>
					</div>
					<div className="col-12 col-lg-6">
						{slider("mouth.width", "Mouth width")}
						{slider("mouth.height", "Lip fullness")}
						{slider("mouth.y", "Mouth position")}
					</div>
				</div>
			) : null}
			{tab === "Other" ? (
				<div className="row gx-3">
					<div className="col-12 col-lg-6">
						{picker("glasses", "Glasses")}
						{picker("accessories", "Accessories")}
						{picker("eyeLine", "Eye line")}
					</div>
					<div className="col-12 col-lg-6">
						{picker("smileLine", "Smile line")}
						{slider("smileLine.size", "Smile line size")}
						{picker("miscLine", "Other lines")}
					</div>
				</div>
			) : null}
		</>
	);
};

export const FaceEditorModal = ({
	colors,
	imgURL,
	initialFace,
	jersey,
	name,
	onHide,
	onSave,
	season,
	tid,
}: {
	colors: [string, string, string] | undefined;
	// The photo currently set on the player, if any. Shown beside the face so
	// there's something to match against while editing - and saving a face
	// replaces it, so this is the last look at what's being given up.
	imgURL?: string;
	// The player's current face, or undefined if he only ever had an image.
	initialFace: FaceConfig | undefined;
	jersey: string | undefined;
	// Whose uniform that is and from when (see PlayerPicture), if anybody's.
	season?: number;
	tid?: number;
	name: string;
	onHide: () => void;
	// Whether it went in - if not, this stays open to try again.
	onSave: (face: FaceConfig) => Promise<boolean>;
}) => {
	// The face is edited as JSON text, and the controls write back into that same
	// text. One source of truth means pasting a config and nudging a slider are
	// the same operation, and the textarea always shows exactly what will save.
	const [text, setText] = useState(() =>
		JSON.stringify(withoutRetired(initialFace ?? generate()), undefined, 2),
	);
	const [saving, setSaving] = useState(false);
	// Stays "Copied" for the rest of the modal's life. It's a confirmation, not
	// a mode, and a label that flips back after a couple of seconds just makes
	// you wonder whether it worked.
	const [copied, setCopied] = useState(false);

	const face = parseFaceJson(text) as FaceConfig | undefined;

	return (
		<Modal onHide={onHide} show size="xl" scrollable>
			<Modal.Header closeButton>
				<Modal.Title>{name}</Modal.Title>
			</Modal.Header>
			<Modal.Body>
				<div className="row g-3">
					{/* On a phone the face stays in sight over the controls. */}
					<div className="player-face-top col-12 col-md-4 position-sticky align-self-start z-3 pb-1">
						<div className="d-flex d-md-block gap-3 justify-content-center">
							<div className="player-face-preview">
								{face ? (
									<PlayerPicture
										colors={colors}
										face={face}
										jersey={jersey}
										season={season}
										tid={tid}
									/>
								) : null}
							</div>
							{imgURL ? (
								<div className="player-face-photo">
									<div className="text-body-secondary small mt-md-2">
										Current photo
									</div>
									<img alt="" src={imgURL} />
								</div>
							) : null}
						</div>
					</div>
					<div className="col-12 col-md-8">
						<FaceEditorControls
							colors={colors}
							jersey={jersey}
							setText={setText}
							text={text}
						/>
					</div>
				</div>
			</Modal.Body>
			<Modal.Footer>
				<button
					className="btn btn-secondary me-auto"
					onClick={async () => {
						try {
							await navigator.clipboard.writeText(FACE_FROM_PHOTO_PROMPT);
							setCopied(true);
						} catch {
							showNotification({
								type: "error",
								text: "Couldn't write to the clipboard.",
							});
						}
					}}
					type="button"
				>
					{copied ? "Copied" : "Copy prompt"}
				</button>
				<button
					className="btn btn-secondary"
					onClick={() => {
						setText(
							JSON.stringify(
								generate(undefined, { extra: true }),
								undefined,
								2,
							),
						);
					}}
					type="button"
				>
					Randomize
				</button>
				<button className="btn btn-secondary" onClick={onHide} type="button">
					Cancel
				</button>
				<button
					className="btn btn-primary"
					disabled={!face || saving}
					onClick={async () => {
						if (!face) {
							return;
						}
						setSaving(true);
						try {
							// No success toast: the modal closes and the face on the page
							// changes, which says it better than a message does.
							if (await onSave(face)) {
								onHide();
							}
						} catch (error) {
							showNotification({
								type: "error",
								text: (error as Error).message,
							});
						} finally {
							setSaving(false);
						}
					}}
					type="button"
				>
					Save
				</button>
			</Modal.Footer>
		</Modal>
	);
};

export const PlayerFaceModal = ({
	pid,
	...props
}: Omit<ComponentProps<typeof FaceEditorModal>, "onSave"> & {
	pid: number;
}) => (
	<FaceEditorModal
		{...props}
		onSave={async (face) => {
			const saved = await toWorker("main", "updatePlayerFace", { pid, face });
			// (Turned away - a shared league still catching up, which says so
			// itself: nothing saved, so the rows keep his face.)
			if (saved === undefined) {
				return false;
			}
			updatePlayerFaceData(pid, saved);
			return true;
		}}
	/>
);
