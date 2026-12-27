import { useState } from "react";
import { FaceEditorModal } from "../../components/PlayerFaceModal.tsx";
import { PlayerPicture } from "../../components/PlayerPicture.tsx";
import clsx from "clsx";

export const Face = ({
	face,
	onChange,
	randomizeFace,
}: {
	face: string;
	onChange: (face: string) => void;
	randomizeFace: () => void;
}) => {
	let parsedFace;
	try {
		parsedFace = JSON.parse(face);
	} catch {}

	const [editJson, setEditJson] = useState(false);
	const [showEditor, setShowEditor] = useState(false);

	return (
		<div className="d-flex gap-3">
			<div style={{ height: 225, width: 150 }}>
				{parsedFace ? (
					<PlayerPicture face={parsedFace} season={undefined} tid={undefined} />
				) : (
					"Invalid JSON"
				)}
			</div>
			<div className="flex-grow-1">
				<div
					className={clsx(
						"d-flex gap-2",
						editJson ? undefined : "mt-4 flex-column align-items-start",
					)}
				>
					<button
						type="button"
						className="btn btn-secondary"
						onClick={() => {
							setShowEditor(true);
						}}
					>
						Face editor
					</button>
					<button
						type="button"
						className="btn btn-secondary"
						onClick={randomizeFace}
					>
						Randomize
					</button>
					<button
						type="button"
						className="btn btn-secondary"
						onClick={() => {
							setEditJson((value) => !value);
						}}
					>
						Edit raw JSON
					</button>
				</div>
				{editJson ? (
					<textarea
						className="form-control mt-2"
						onChange={(event) => {
							onChange(event.target.value);
						}}
						rows={10}
						value={face}
					/>
				) : null}
			</div>
			{showEditor ? (
				<FaceEditorModal
					colors={undefined}
					initialFace={parsedFace}
					jersey={undefined}
					name="Face editor"
					onHide={() => {
						setShowEditor(false);
					}}
					onSave={async (face) => {
						onChange(JSON.stringify(face));
						return true;
					}}
				/>
			) : null}
		</div>
	);
};
