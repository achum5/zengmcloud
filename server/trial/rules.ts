// node server/trial/rules.ts OUT: the room rules the game's devices use now
// (public/firestore.rules), and beside them the moves GMs send a server.

import { readFile, writeFile } from "node:fs/promises";

const LEAGUES = "    match /leagues/{code} {\n";
const ORDERS = `      // A GM's move, for the league's server to play and answer (server/).
      match /orders/{id} {
        allow get: if signedIn();
        allow create: if signedIn()
                      && request.resource.data.keys()
                           .hasOnly(['tid', 'name', 'param', 'answer', 'at'])
                      && request.resource.data.tid is int
                      && request.resource.data.name is string
                      && request.resource.data.param is string
                      && request.resource.data.param.size() < 20000
                      && request.resource.data.answer == null
                      && request.resource.data.at == request.time;
      }

`;

const rules = await readFile("public/firestore.rules", "utf8");
const [before, after, ...more] = rules.split(LEAGUES);
if (after === undefined || more.length > 0) {
	throw new Error("The rules have no one place for a league's");
}
await writeFile(process.argv[2]!, `${before}${LEAGUES}${ORDERS}${after}`);
