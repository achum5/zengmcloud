import { useEffect, useMemo } from "react";
import { photoOf } from "../../../../common/playerPhoto.ts";
import {
	refreshPlayerFace,
	usePlayerFace,
	type PlayerFace,
} from "../../../util/playerFaces.ts";

// Loads one player's face and build, and hands it back once it has it (null:
// he has none to load). Rendered once per player, out of sight, by whichever
// 3D picture needs them.
export const FaceLoader = ({
	pid,
	season,
	lid,
	onFace,
}: {
	pid: number;
	season: number | undefined;
	lid: number | undefined;
	onFace: (pid: number, face: PlayerFace | null) => void;
}) => {
	const asked = usePlayerFace(pid, season, lid);
	// (A photo only where he has one: see photoOf.)
	const face = useMemo(
		() => asked && { ...asked, imgURL: photoOf(asked.imgURL) },
		[asked],
	);
	// Asked again as the picture opens: his gear may have been picked since
	// it was cached (see refreshPlayerFace).
	useEffect(() => {
		refreshPlayerFace(pid);
	}, [pid]);
	useEffect(() => {
		if (face !== undefined) {
			onFace(pid, face);
		}
	}, [face, onFace, pid]);
	return null;
};
