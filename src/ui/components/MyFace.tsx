import type { FaceConfig } from "facesjs";
import { Face } from "facesjs/react";
import fastDeepEqual from "fast-deep-equal";
import { useMemo, useState } from "react";
import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { parseUniform } from "../../common/uniform.ts";
import { registerUniformJersey } from "../util/uniformJersey.ts";
import { usePortraitJersey } from "../util/portraitJerseys.ts";
import { stubbleShave } from "../../common/stubbleShade.ts";

const isChristmas = () => {
	const now = new Date();
	return now.getMonth() === 11 && now.getDate() === 25;
};

// What faces.js is told on top of the face itself: team colors, uniform,
// stubble tint. Shared with anything else that draws a face (the face
// converter's review sheets), so a face looks the same everywhere.
export const faceOverrides = (
	colors: [string, string, string],
	jersey: string,
	shave: string | undefined,
) => {
	let o;
	if (__SPORT === "baseball") {
		const [jerseyId, accessoryId] = jersey.split(":");
		o = {
			teamColors: colors,
			jersey: { id: jerseyId! },
			accessories: { id: accessoryId! } as { id: string },
		};
	} else {
		// A custom uniform travels inside the jersey string. Build its SVG,
		// register it into the faces.js table, and point the override at it -
		// from here on it is a preset like any other.
		const spec = parseUniform(jersey);
		o = {
			teamColors: colors,
			jersey: { id: spec ? registerUniformJersey(spec, colors) : jersey },
		} as {
			teamColors: [string, string, string];
			jersey: { id: string };
			accessories?: { id: string };
		};
	}

	if (isChristmas()) {
		o.accessories = { id: "santa-hat" };
	}
	if (shave !== undefined) {
		(o as any).head = { shave };
	}
	return o;
};

export const MyFace = ({
	colors = DEFAULT_TEAM_COLORS,
	face,
	jersey = DEFAULT_JERSEY,
	lazy,
	plainJersey,
	season,
	tid,
}: {
	colors?: [string, string, string];
	face: FaceConfig;
	jersey?: string;
	lazy?: boolean;
	// The jersey style itself, never the team's jersey picture (the editors
	// that pick the style).
	plainJersey?: boolean;
	// The season it's drawn for, if not today's (or the page's, see
	// PortraitSeason): its team's jersey then.
	season?: number;
	// The team whose look it's drawn in, where known: its jersey picture
	// even when another team's colors are the same.
	tid?: number;
}) => {
	// Face redraws the whole SVG, which is slow, whenever face or overrides is a new object. Data from the worker is a new object on every update even if nothing changed, so keep the previous face while its contents are the same.
	const [stableFace, setStableFace] = useState(face);
	if (face !== stableFace && !fastDeepEqual(face, stableFace)) {
		setStableFace(face);
	}

	// Stubble tinted to the hair (see stubbleShade). Keyed on the two inputs so
	// a face facesjs has already merged the tint into does not re-render.
	const shave = stubbleShave(stableFace?.head?.shave, stableFace?.hair?.color);

	// The team's own jersey, if the league has a picture of it.
	const pictured = usePortraitJersey(colors, jersey, plainJersey, season, tid);
	const worn = pictured ?? jersey;

	const overrides = useMemo(
		() => faceOverrides(colors, worn, shave),
		// colors is an array; depend on its members so a fresh array with the same
		// values doesn't needlessly re-generate the face.
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[colors?.[0], colors?.[1], colors?.[2], worn, shave],
	);

	return (
		<Face
			face={stableFace}
			ignoreDisplayErrors
			lazy={lazy}
			overrides={overrides}
			style={{
				aspectRatio: "2/3",
			}}
		/>
	);
};
