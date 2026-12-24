import { withoutRetired, type FaceConfig } from "facesjs";

// EVERY SLOT OF A FACE, filled. faces.js draws a face slot by slot and only
// dresses the slots a face has: the team's jersey and colors the game puts on
// him are merged into his own `jersey` and `teamColors`, so a face stored
// without a `jersey` slot is drawn bare-shouldered on every page, whatever
// team he plays for; one without `body`, `hair`, `head` or `accessories`
// throws partway and is drawn in pieces. A face can come from anywhere - a
// pasted config, a chat AI's answer, a league file - so the game completes
// it where it saves one and again where it draws one, with each missing slot
// in its plain option (the same one the photo prompt tells a model to use for
// anything it can't read).

export const FACE_SLOTS = [
	"accessories",
	"body",
	"ear",
	"eye",
	"eyeLine",
	"eyebrow",
	"facialHair",
	"glasses",
	"hair",
	"hairBg",
	"head",
	"jersey",
	"miscLine",
	"mouth",
	"nose",
	"smileLine",
] as const;

export type FaceSlot = (typeof FACE_SLOTS)[number];

export const FACE_SLOT_DEFAULTS: Record<FaceSlot, object> = {
	accessories: { id: "none" },
	body: { id: "body", color: "#bb876f", size: 1 },
	ear: { id: "ear2", size: 1 },
	eye: { id: "eye13", angle: 0 },
	eyeLine: { id: "none" },
	eyebrow: { id: "eyebrow15", angle: 0 },
	facialHair: { id: "none" },
	glasses: { id: "none" },
	hair: { id: "short", color: "#272421", flip: false },
	hairBg: { id: "none" },
	head: { id: "head5", shave: "rgba(0,0,0,0)" },
	jersey: { id: "jersey" },
	miscLine: { id: "none" },
	mouth: { id: "straight", flip: false },
	nose: { id: "nose7", flip: false, size: 1 },
	smileLine: { id: "none", size: 1 },
};

export const DEFAULT_FATNESS = 0.4;
export const DEFAULT_FACE_TEAM_COLORS = ["#89bfd3", "#7a1319", "#07364f"];

const isRecord = (value: unknown): value is Record<string, any> =>
	typeof value === "object" && value !== null && !Array.isArray(value);

// What a face is missing: its slots that aren't there (or aren't an object),
// and whether fatness and teamColors are.
export const missingFaceParts = (face: Record<string, any>) => ({
	slots: FACE_SLOTS.filter((slot) => !isRecord(face[slot])),
	fatness: typeof face.fatness !== "number",
	teamColors: !Array.isArray(face.teamColors),
});

// The face with every slot it lacks filled in, and any drawing faces.js no
// longer has as the one that took its place. A face that lacks nothing is
// handed back as it is - the same object - so a page drawing hundreds of them
// makes nothing new and redraws nothing.
export const completeFace = <T extends FaceConfig | Record<string, any>>(
	given: T,
): T => {
	const face = withoutRetired(given);
	const missing = missingFaceParts(face as Record<string, any>);
	if (missing.slots.length === 0 && !missing.fatness && !missing.teamColors) {
		return face;
	}
	const out: Record<string, any> = { ...face };
	if (missing.fatness) {
		out.fatness = DEFAULT_FATNESS;
	}
	if (missing.teamColors) {
		out.teamColors = [...DEFAULT_FACE_TEAM_COLORS];
	}
	for (const slot of missing.slots) {
		out[slot] = { ...FACE_SLOT_DEFAULTS[slot] };
	}
	return out as T;
};
