import { changeTracker } from "../../db/changeTracker.ts";
import pick from "./pick.ts";

// In an online league the All-Stars are picked as soon as their game is next,
// where the league is simmed, and go out with what got it there (afterAction.ts),
// or by themselves when that was a league mate's own game (pickAllStars.ts).
// (Alone they are picked when they're first looked at. Here each league mate who
// looked had picked, and shuffled, some of their own.)
//
// In a window of its own: whatever got the league there has closed its own by
// then, and what is written outside one stays on this device.
const pickWhenNext = () => changeTracker.runCaptured(pick);

export default pickWhenNext;
