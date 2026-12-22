import isEqual from "fast-deep-equal";
import type { LiveScore } from "../../common/types.ts";
import { local, localActions } from "./local.ts";

// How a live game's 3D picture on this page has it (see liveShown.ts) -
// undefined, its picture gone.
export const showLive = (gid: number, score: LiveScore | undefined) => {
	const { mpLiveSeen, mpLiveShown: was } = local.getState();
	const i = was.findIndex((one) => one.gid === gid);
	if (i < 0 ? !score : isEqual(was[i]!.score, score)) {
		return;
	}
	const others = was.filter((one) => one.gid !== gid);
	localActions.update(
		score
			? {
					mpLiveShown: [...others, { gid, score }],
					mpLiveSeen: { ...mpLiveSeen, [gid]: score },
				}
			: { mpLiveShown: others },
	);
};
