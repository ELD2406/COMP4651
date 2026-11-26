#!/usr/bin/env bash
set -euo pipefail

# One-time bootstrap script for running COMP4651 on a fresh AWS EC2 instance
# (supports Ubuntu 22.04/24.04 and Amazon Linux 2023).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
VENV_DIR="${REPO_ROOT}/.venv"

echo "==> Repo root: ${REPO_ROOT}"

if command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -y
  sudo apt-get install -y openjdk-17-jre-headless curl git python3-venv python3-pip
elif command -v dnf >/dev/null 2>&1; then
  sudo dnf install -y java-17-amazon-corretto-headless curl git python3 python3-pip
elif command -v yum >/dev/null 2>&1; then
  sudo yum install -y java-17-amazon-corretto-headless curl git python3 python3-pip
else
  echo "Unsupported package manager; ensure Java 17+, curl, git, and Python 3.11+ are installed." >&2
fi

if python3 -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)'; then
  python3 -m venv "${VENV_DIR}"
  "${VENV_DIR}/bin/python" -m pip install --upgrade pip
  "${VENV_DIR}/bin/pip" install pyspark pandas numpy matplotlib pyarrow boto3 ipykernel
else
  echo "==> System Python < 3.11; installing uv to provision Python 3.12..."
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="${HOME}/.local/bin:${PATH}"
  uv venv --python 3.12 "${VENV_DIR}"
  uv pip install --python "${VENV_DIR}/bin/python" pyspark pandas numpy matplotlib pyarrow boto3 ipykernel
fi

"${VENV_DIR}/bin/python" -m ipykernel install --user --name comp4651-aws --display-name "COMP4651 (AWS EC2)"

# Download raw H&M CSV datasets if missing (local -> optional S3 -> HuggingFace fallback)
RAW_DIR="${REPO_ROOT}/h-and-m-personalized-fashion-recommendations/data/raw"
mkdir -p "${RAW_DIR}"
HF_BASE="https://huggingface.co/datasets/einrafh/hnm-fashion-recommendations-data/resolve/main/data/raw"
AWS_S3_BUCKET="${AWS_S3_BUCKET:-}"
AWS_S3_PREFIX="${AWS_S3_PREFIX:-raw}"

for fname in articles.csv customers.csv transactions_train.csv; do
  target="${RAW_DIR}/${fname}"
  if [[ -s "${target}" ]]; then
    echo "==> Found existing ${target}"
    continue
  fi
  part="${target}.part"
  rm -f "${part}"
  downloaded=false
  if [[ -n "${AWS_S3_BUCKET}" ]] && command -v aws >/dev/null 2>&1; then
    dataset_name="${fname%.csv}"
    dataset_name="${dataset_name%_train}"
    for key in "${AWS_S3_PREFIX}/${dataset_name}/${fname}" "${AWS_S3_PREFIX}/${fname}" "data/raw/${fname}"; do
      if aws s3 cp "s3://${AWS_S3_BUCKET}/${key#/}" "${part}" >/dev/null 2>&1; then
        mv "${part}" "${target}"
        downloaded=true
        echo "==> Downloaded ${fname} from s3://${AWS_S3_BUCKET}/${key#/}"
        break
      fi
    done
  fi
  if [[ "${downloaded}" != "true" ]]; then
    echo "==> Downloading ${fname} from HuggingFace..."
    curl -fL --retry 3 -C - -o "${part}" "${HF_BASE}/${fname}"
    mv "${part}" "${target}"
  fi
done

echo ""
echo "AWS EC2 environment ready."
echo "1. Open notebooks/02_hm_pyspark_full_pipeline.ipynb in Antigravity IDE (Remote-SSH) or Jupyter."
echo "2. Select kernel: COMP4651 (AWS EC2) (${VENV_DIR}/bin/python)"
echo "3. Optional S3 output upload after running the notebook:"
echo "   aws s3 sync \"${REPO_ROOT}/s3/analytics\" \"s3://your-bucket-name/analytics\""
