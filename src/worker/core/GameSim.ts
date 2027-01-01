import { bySport } from "../../common/sportFunctions.ts";
import g from "../util/g.ts";
import GameSimBaseball from "./GameSim.baseball/index.ts";
import GameSimBasketball from "./GameSim.basketball/index.ts";
import GameSimBasketballRealistic from "./GameSim.basketball/realistic.ts";
import GameSimFootball from "./GameSim.football/index.ts";
import GameSimHockey from "./GameSim.hockey/index.ts";

// What a game is played on: in basketball the league's pick, or the realistic
// one for college's, which is what college is tuned to.
export const getGameSim = (college = false) =>
	bySport<
		| typeof GameSimBaseball
		| typeof GameSimFootball
		| typeof GameSimBasketball
		| typeof GameSimHockey
	>({
		baseball: GameSimBaseball,
		basketball:
			!college && g.get("gameSimEngine") === "original"
				? GameSimBasketball
				: GameSimBasketballRealistic,
		football: GameSimFootball,
		hockey: GameSimHockey,
	});

type GameSimClass = ReturnType<typeof getGameSim>;

// (A school in it makes it a college game.)
export const createGameSim = (
	options: ConstructorParameters<typeof GameSimBasketball>[0] & {
		dh?: boolean;
	},
): InstanceType<GameSimClass> => {
	const GameSim = getGameSim(options.college?.some((side) => side));
	return new GameSim(options as any);
};
