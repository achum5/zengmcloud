import { shallow } from "zustand/shallow";
import type { LocalStateUI, MpLiveBroadcast } from "../../common/types.ts";
import { local } from "../util/local.ts";

// THE LIVE GAME THIS DEVICE FOLLOWS OR PLAYS FOR OTHERS (mpLiveBroadcast), in
// two halves. Which game it is, whose, and how it's shown: that hardly ever
// changes, and anything on a page may ask for it. And where it has got to:
// that moves up to four times a second, all game long, and whatever asks for
// it is drawn again each time - the page's whole box score, or the whole of
// today's page, under a 3D picture that needs the time for its next frame. So
// it is asked for apart, and only by what steps the game by it.

type At = Pick<MpLiveBroadcast, "cursor" | "sync" | "recvAt">;
export type LiveBroadcast = Omit<MpLiveBroadcast, keyof At>;

export const liveBroadcastOf = ({
	mpLiveBroadcast,
}: Pick<LocalStateUI, "mpLiveBroadcast">): LiveBroadcast | undefined => {
	if (!mpLiveBroadcast) {
		return undefined;
	}
	const { cursor, sync, recvAt, ...rest } = mpLiveBroadcast;
	return rest;
};

export const useLiveBroadcast = (): LiveBroadcast | undefined =>
	local(liveBroadcastOf, shallow);

const NOWHERE: At = { cursor: 0 };
export const liveBroadcastAt = (
	{ mpLiveBroadcast }: Pick<LocalStateUI, "mpLiveBroadcast">,
	asked: boolean,
): At =>
	asked && mpLiveBroadcast
		? {
				cursor: mpLiveBroadcast.cursor,
				sync: mpLiveBroadcast.sync,
				recvAt: mpLiveBroadcast.recvAt,
			}
		: NOWHERE;

// (`asked`: not while nothing goes by it.)
export const useLiveBroadcastAt = (asked: boolean): At =>
	local((state) => liveBroadcastAt(state, asked), shallow);
