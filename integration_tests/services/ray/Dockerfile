# A Ray head with MageML from this repository, for the Ray executor's tests
# (integration_tests/ray). MageML goes into its own environment, so its pinned packages
# never touch Ray's; `mage` is on the PATH the jobs' commands run with.
FROM rayproject/ray:2.52.1-py312-cpu

USER root
RUN pip install --no-cache-dir uv==0.11.29 \
    && uv venv /opt/mage --python "$(command -v python)"
COPY . /tmp/mage-ml
# The Rust extension from PyPI, not built here (a Rust toolchain and a Polars build on every
# run): the newest published version, even when the repository is a version ahead of it.
RUN echo "column-atlas-native==${COLUMN_ATLAS_NATIVE:-0.2.3}" > /tmp/overrides.txt \
    && uv pip install --python /opt/mage/bin/python --no-cache --no-sources \
       --override /tmp/overrides.txt "/tmp/mage-ml[postgres]" \
    && rm -rf /tmp/mage-ml /tmp/overrides.txt \
    && chown -R ray /opt/mage
ENV PATH="$PATH:/opt/mage/bin"
USER ray
