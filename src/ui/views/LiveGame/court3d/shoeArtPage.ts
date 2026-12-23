import { toWorker } from "../../../util/toWorker.ts";
import { shoeArtsFrom } from "./shoeArtLoad.ts";

// ON THE PAGE, a shoe's picture kept in the league is asked of the league. (A
// court off the page asks the page: see courtLooks.ts.)
shoeArtsFrom(async (ids) => await toWorker("main", "getJerseySkins", ids));
