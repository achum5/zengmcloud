import { updateRecordForGameResult } from "../../common/updateRecordForGameResult.ts";

// THE LAST LINE OF A LIVE GAME IS IN: its box score as a final's, its result in
// both teams' records - the same for every picture of it.
export const liveGameOver = (boxScore: any, otl: boolean) => {
	boxScore.time = "0:00";
	boxScore.gameOver = true;
	boxScore.possession = undefined;
	if (!boxScore.exhibition) {
		for (const t of boxScore.teams) {
			updateRecordForGameResult(t, boxScore, otl, 1);
		}
	}
};
