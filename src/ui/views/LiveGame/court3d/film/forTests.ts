import { setFilm } from "./load.ts";

// (For tests: the film as the game has it, from the repository's own file.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
export const filmBytes = async (): Promise<Uint8Array> => {
	const [{ readFileSync }, { gunzipSync }] = await Promise.all([
		importNode("node:fs"),
		importNode("node:zlib"),
	]);
	return gunzipSync(readFileSync("public/img/moves/film.bin"));
};
export const filmForTests = async (): Promise<void> => {
	setFilm(await filmBytes());
};
