import { NARROW_W } from "../../components/pictureControls.tsx";

// HOW BIG EACH PICTURE IN THE QUAD BOX IS (see SideGames.tsx): two across, in
// the width there is, and - full size - the height; 16:9, or 4:3 where that
// would come out under NARROW_W wide, as every 3D picture goes.
export const QUAD_GAP = 4;
export const quadCell = ({
	n,
	width,
	height = Infinity,
}: {
	n: number;
	width: number;
	height?: number;
}): { width: number; ratio: "16 / 9" | "4 / 3" } => {
	const down = Math.ceil(n / 2);
	const w = Math.floor((width - QUAD_GAP) / 2);
	const h = (height - QUAD_GAP * (down - 1)) / down;
	const wide = Math.min(w, Math.floor((h * 16) / 9));
	return wide >= NARROW_W
		? { width: wide, ratio: "16 / 9" }
		: { width: Math.min(w, Math.floor((h * 4) / 3)), ratio: "4 / 3" };
};
