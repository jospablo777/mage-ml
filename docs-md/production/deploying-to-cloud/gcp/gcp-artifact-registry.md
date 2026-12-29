# Push Docker Image to GCP Artifact Registry

MageML has no published Docker image, so a GCP deployment needs a MageML image in your own
registry. Here are the instructions for pushing a Docker image to GCP Artifact Registry:

1.  Create a repository on
    [GCP Artifact Registry](https://console.cloud.google.com/artifacts) by
    clicking the **`+ CREATE REPOSITORY`** button.

    - Fill in the **Name**
    - Choose Docker as the **Format**
    - Choose any **Location type**
    - Choose any **Encryption**
    - Click **`CREATE`**

2.  Click on the newly created repository (e.g. `mage-docker`).
3. Near the top of the page, click the link **`SETUP INSTRUCTIONS`** or read these
    [instructions](https://cloud.google.com/artifact-registry/docs/docker/authentication)
    to set up authentication for Docker.

    - Run the following command in your terminal:

        ```bash
        gcloud auth configure-docker [region]-docker.pkg.dev
        ```

    - An example command could look like this:

        ```bash
        gcloud auth configure-docker us-west2-docker.pkg.dev
        ```

4. Build the MageML Docker image from the root of the MageML repository. MageML has no
    published image (`mageai/mageai` on Docker Hub is upstream Mage).

    ```bash
    git clone https://github.com/jospablo777/mage-ml.git && cd mage-ml
    docker build -t mageml:latest .
    ```

    - If your local workstation is using macOS and a silicon chip (e.g. M1, M2,
    etc), then run this command instead:

        ```bash
        docker build --platform linux/amd64 -t mageml:latest .
        ```

5.  Tag the MageML Docker image or use a previously tagged Docker image you
    built when following this [CI/CD guide](../../ci-cd/overview.md):

    - Sample commands if using the MageML image built above:

        ```bash
        docker tag mageml:latest [region]-docker.pkg.dev/[project_id]/[repository]/mageml:latest
        ```

        - An example command could look like this:

            ```bash
            docker tag mageml:latest us-west2-docker.pkg.dev/materia-284023/mage-docker/mageml:latest
            ```

    - Sample commands if using previously tagged a custom Docker image using the tag `mageprod:latest`:

        ```bash
        docker tag mageprod:latest [region]-docker.pkg.dev/[project_id]/[repository]/mageml:latest
        ```

        - An example command could look like this if you previously tagged your custom Docker image with the tag `mageprod:latest`:

            ```bash
            docker tag mageprod:latest us-west2-docker.pkg.dev/materia-284023/mage-docker/mageml:latest
            ```

6.  Push the local Docker image to GCP Artifact Registry:

    ```bash
    docker push [region]-docker.pkg.dev/[project_id]/[repository]/mageml:latest
    ```

    - An example command could look like this:

        ```bash
        docker push us-west2-docker.pkg.dev/materia-284023/mage-docker/mageml:latest
        ```
