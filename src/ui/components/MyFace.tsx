import type { FaceConfig } from "facesjs";
import fastDeepEqual from "fast-deep-equal";
import { useMemo, useState } from "react";
import { DEFAULT_JERSEY, DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { faceOverrides } from "../util/faceSvg.ts";
import { usePortraitJersey } from "../util/portraitJerseys.ts";
import { stubbleShave, whiskerColor } from "../../common/stubbleShade.ts";
import { completeFace } from "../../common/faceSlots.ts";
import { Face } from "./Face.tsx";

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
	season: number | undefined;
	// The team whose look it's drawn in, if one's: its jersey picture even
	// when another team's colors are the same.
	tid: number | undefined;
}) => {
	// Face redraws the whole SVG, which is slow, whenever face or overrides is a new object. Data from the worker is a new object on every update even if nothing changed, so keep the previous face while its contents are the same.
	const [stableFace, setStableFace] = useState(face);
	if (face !== stableFace && !fastDeepEqual(face, stableFace)) {
		setStableFace(face);
	}

	// Every slot filled, so a face saved without one is still drawn whole and
	// in his team's jersey (see common/faceSlots.ts) - the same object when
	// none is missing.
	const drawn = useMemo(() => completeFace(stableFace), [stableFace]);

	// Stubble tinted to the hair (see stubbleShade). Keyed on the two inputs so
	// a face facesjs has already merged the tint into does not re-render.
	const shave = stubbleShave(stableFace?.head?.shave, whiskerColor(stableFace));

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
			face={drawn}
			ignoreDisplayErrors
			lazy={lazy}
			overrides={overrides}
			style={{
				aspectRatio: "2/3",
			}}
		/>
	);
};
