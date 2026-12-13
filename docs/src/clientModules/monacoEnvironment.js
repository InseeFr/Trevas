/**
 * Docusaurus serves under `baseUrl` `/Trevas`. Webpack then emits Monaco
 * worker chunks as bare ESM that the browser cannot load (Storybook uses `/`
 * and works). A minimal blob worker avoids that fetch failure so the editor
 * (markers + hover) stays usable for the docs playground.
 */
if (typeof window !== 'undefined') {
	window.MonacoEnvironment = {
		getWorker() {
			const blob = new Blob(['self.onmessage = function () {};'], {
				type: 'text/javascript',
			});
			return new Worker(URL.createObjectURL(blob));
		},
	};
}
