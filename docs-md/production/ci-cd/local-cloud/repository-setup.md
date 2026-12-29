# Repository setup

*Set up your MageML project repository.*

1.  Build the MageML image from a clone of the repository. There is no published MageML
    image; `mageai/mageai` is upstream Mage.

    ```bash
    git clone https://github.com/jospablo777/mage-ml.git
    cd mage-ml
    docker build --platform linux/amd64 --tag mageml:latest .
    ```

    Use `--platform linux/amd64` when you deploy to amd64 machines, so the base image and
    your project image match.
2.  Create a parent folder for your MageML project (e.g. `my_team`).
3.  Change directory (e.g. `cd my_team`) into the parent folder and start MageML
    locally. For example:

    ```bash
    docker run -it -p 6789:6789 -v $(pwd):/home/src mageml:latest \
      /app/run_app.sh mage start demo_project
    ```

    For more examples, read the [setup guide](../../../getting-started/setup.md).

4.  Once you’re done developing, create a `Dockerfile` in the parent folder of your
    project (e.g. `my_team/Dockerfile`). Replace all instances of the string
    `[project_name]` with your project name (e.g. `demo_project`):

    ```dockerfile
    FROM mageml:latest

    ARG PROJECT_NAME=[project_name]
    ARG MAGE_CODE_PATH=/home/mage_code
    ARG USER_CODE_PATH=${MAGE_CODE_PATH}/${PROJECT_NAME}

    WORKDIR ${MAGE_CODE_PATH}

    # Replace [project_name] with the name of your project (e.g. demo_project)
    COPY ${PROJECT_NAME} ${PROJECT_NAME}

    # Set the USER_CODE_PATH variable to the path of user project.
    # The project path needs to contain project name.
    # Replace [project_name] with the name of your project (e.g. demo_project)
    ENV USER_CODE_PATH=${USER_CODE_PATH}

    # Install custom Python libraries. The image has no pip; uv installs them,
    # constrained to the versions MageML ships.
    RUN uv pip install --python "$(command -v python3)" \
          --constraint "$MAGE_RUNTIME_CONSTRAINTS" \
          --requirement ${USER_CODE_PATH}/requirements.txt
    # Install custom libraries within 3rd party libraries (e.g. dbt packages)
    RUN python3 /app/install_other_dependencies.py --path ${USER_CODE_PATH}

    ENV PYTHONPATH="${PYTHONPATH}:/home/mage_code"

    CMD ["/bin/sh", "-c", "/app/run_app.sh"]
    ```

5.  Your current folder structure should look like this:
    ```
    my_team/
    |   demo_project/
    |   Dockerfile
    ```
6.  Build a custom Docker image using `mageml:latest` as the base and
    the newly created Dockerfile as the additional set of instructions:

    ```
    docker build --platform linux/amd64 --tag mageprod:latest .
    ```

> [!NOTE]
> Change `mageprod` to any other name. You’ll need this tag name when
> deploying to production in the cloud.

7.  To test the new image works, run the following command:
    ```bash
    docker run -it -p 6789:6789 mageprod:latest /app/run_app.sh mage start demo_project
    ```
8.  Open your browser and go to http://localhost:6789/
    1. You should see all your pipelines there.
    1. Changing the contents of files won’t change the contents on your local
       file system because all your code was packaged together within the Docker
       image (this is intentional).
9.  The next steps depend on your deployment method. If you are using
    [Terraform](../../deploying-to-cloud/using-terraform.md), use the previous
    tag name (e.g. `mageprod`) when pushing the Docker image to a remote Docker
    registry. The Terraform templates deploy the upstream `mageai/mageai` image by default;
    point them at your image instead.
