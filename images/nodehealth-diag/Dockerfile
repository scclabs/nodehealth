# syntax=docker/dockerfile:1.7
#
# Multi-stage production diagnostic benchmark image for NodeHealth L3 Jobs:
#   - nccl-tests (all_reduce_perf, alltoall_perf, sendrecv_perf)
#   - nvbandwidth (HBM / PCIe H2D-D2H / D2D P2P matrix)
#   - gemm_sdc_bench (native CUDA C++ multi-GPU BF16/FP16/FP8 Tensor Core GEMM + bit-exact SDC + NVML thermal)
#   - perftest compiled with CUDA GPUDirect RDMA support (ib_write_bw / ib_write_lat)
#   - STREAM OpenMP (per-NUMA host memory bandwidth)
#   - NVIDIA DCGM CLI (dcgmi) + fio + infiniband-diags
#
# Compatible with NodeHealth's readOnlyRootFilesystem=true, non-privileged sandbox.

ARG CUDA_DEVEL_IMAGE=nvcr.io/nvidia/cuda:12.9.1-devel-ubuntu22.04
ARG CUDA_RUNTIME_IMAGE=nvcr.io/nvidia/cuda:12.9.1-base-ubuntu22.04

# ---------- Stage 1: Build native C/C++/CUDA benchmarks ----------
FROM ${CUDA_DEVEL_IMAGE} AS builder
ARG DEBIAN_FRONTEND=noninteractive
ARG NCCL_TESTS_REF=v2.13.11
ARG NVBANDWIDTH_REF=v0.7
ARG PERFTEST_REF=25.10.0-0.128
ARG BUILD_NCCL_TESTS=true
ARG CUDA_ARCHS="80;89;90;120"

RUN apt-get update && apt-get install -y --no-install-recommends \
    git cmake ninja-build build-essential autoconf automake libtool pkg-config \
    libopenmpi-dev openmpi-bin \
    libibverbs-dev librdmacm-dev libibumad-dev libpci-dev libboost-program-options-dev \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
RUN mkdir -p /out/bin

# 1. nccl-tests (only build target CUDA_ARCHS; reuse prebuilt binaries if present)
RUN if [ "${BUILD_NCCL_TESTS}" = "true" ] && [ ! -x /opt/nccl-tests/build/all_reduce_perf ]; then \
      GENCODE_FLAGS="" && \
      for arch in $(echo "${CUDA_ARCHS}" | tr ';' ' '); do \
        GENCODE_FLAGS="${GENCODE_FLAGS} -gencode=arch=compute_${arch},code=sm_${arch}"; \
      done && \
      LAST_ARCH=$(echo "${CUDA_ARCHS}" | awk -F';' '{print $NF}') && \
      GENCODE_FLAGS="${GENCODE_FLAGS} -gencode=arch=compute_${LAST_ARCH},code=compute_${LAST_ARCH}" && \
      git clone --depth 1 --branch "${NCCL_TESTS_REF}" https://github.com/NVIDIA/nccl-tests.git && \
      make -C nccl-tests -j"$(nproc)" MPI=1 MPI_HOME=/usr/lib/x86_64-linux-gnu/openmpi CUDA_HOME=/usr/local/cuda \
        NVCC_GENCODE="${GENCODE_FLAGS}" && \
      cp nccl-tests/build/all_reduce_perf nccl-tests/build/alltoall_perf nccl-tests/build/sendrecv_perf /out/bin/; \
    elif [ -d /opt/nccl-tests/build ]; then \
      cp /opt/nccl-tests/build/all_reduce_perf /opt/nccl-tests/build/alltoall_perf /opt/nccl-tests/build/sendrecv_perf /out/bin/ 2>/dev/null || true; \
    fi

# 2. nvbandwidth
RUN git clone --depth 1 --branch "${NVBANDWIDTH_REF}" https://github.com/NVIDIA/nvbandwidth.git \
    && cmake -S nvbandwidth -B nvbandwidth/build -G Ninja \
       -DCMAKE_BUILD_TYPE=Release \
       -DCMAKE_CUDA_ARCHITECTURES="${CUDA_ARCHS}" \
    && cmake --build nvbandwidth/build -j"$(nproc)" \
    && cp nvbandwidth/build/nvbandwidth /out/bin/

# 3. Native CUDA C++ gemm_sdc_bench (cuBLAS Tensor Core + bit-exact SDC + NVML)
COPY src/gemm_sdc_bench.cu /src/gemm_sdc_bench.cu
RUN GENCODE_FLAGS="" && \
    for arch in $(echo "${CUDA_ARCHS}" | tr ';' ' '); do \
      GENCODE_FLAGS="${GENCODE_FLAGS} -gencode=arch=compute_${arch},code=sm_${arch}"; \
    done && \
    LAST_ARCH=$(echo "${CUDA_ARCHS}" | awk -F';' '{print $NF}') && \
    GENCODE_FLAGS="${GENCODE_FLAGS} -gencode=arch=compute_${LAST_ARCH},code=compute_${LAST_ARCH}" && \
    nvcc -O3 -std=c++17 ${GENCODE_FLAGS} \
      /src/gemm_sdc_bench.cu \
      -L/usr/local/cuda/lib64/stubs -lcublas -lcublasLt -lnvidia-ml -lpthread \
      -o /out/bin/gemm_sdc_bench

# 4. perftest compiled with CUDA GPUDirect RDMA (--use_cuda) support
RUN git clone --depth 1 --branch "${PERFTEST_REF}" https://github.com/linux-rdma/perftest.git \
    && cd perftest && ./autogen.sh \
    && LDFLAGS="-L/usr/local/cuda/lib64/stubs -Wl,-rpath-link,/usr/local/cuda/lib64/stubs" \
       ./configure --prefix=/out CUDA_H_PATH=/usr/local/cuda/include/cuda.h \
    && make -j"$(nproc)" && make install

# 5. STREAM OpenMP (100M elements, exceeds LLC) with SHA-256 integrity verification
ARG STREAM_C_SHA256=a52bae5e175bea3f7832112af9c085adab47117f7d2ce219165379849231692b
RUN curl -fsSL https://www.cs.virginia.edu/stream/FTP/Code/stream.c -o stream.c \
    && echo "${STREAM_C_SHA256}  stream.c" | sha256sum -c - \
    && gcc -O3 -fopenmp -mcmodel=large -DSTREAM_ARRAY_SIZE=100000000 -DNTIMES=10 stream.c -o /out/bin/stream_omp

# ---------- Stage 2: Minimal runtime image ----------
FROM ${CUDA_RUNTIME_IMAGE}
ARG DEBIAN_FRONTEND=noninteractive
ARG INSTALL_CUDA_RUNTIME_LIBS=true
ARG INSTALL_DCGM=true

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash coreutils jq bc gawk numactl fio ethtool pciutils iproute2 \
    libgomp1 libboost-program-options1.74.0 \
    ibverbs-utils infiniband-diags rdma-core libibverbs1 librdmacm1 libibumad3 libpci3 \
    && if [ "${INSTALL_CUDA_RUNTIME_LIBS}" = "true" ]; then \
         apt-get install -y --no-install-recommends cuda-cudart-12-9 libcublas-12-9 openmpi-bin libopenmpi3; \
       fi \
    && if [ "${INSTALL_DCGM}" = "true" ]; then \
         (apt-get install -y --no-install-recommends datacenter-gpu-manager \
          || apt-get install -y --no-install-recommends datacenter-gpu-manager-4-cuda12); \
       fi \
    && rm -rf /var/lib/apt/lists/*

# Copy libnccl from builder only when runtime base does not already ship libnccl.so.2
# (uses bind mount to avoid leaving a dead 600MB layer when base already includes NCCL).
RUN --mount=type=bind,from=builder,source=/usr/lib/x86_64-linux-gnu,target=/mnt/builder-lib \
    if ! ls /usr/lib/x86_64-linux-gnu/libnccl.so.2* >/dev/null 2>&1; then \
      cp -a /mnt/builder-lib/libnccl.so.2* /usr/lib/x86_64-linux-gnu/; \
    fi

COPY --from=builder /out/bin/ /opt/diag/tools/
COPY bin/ /opt/diag/bin/
RUN chmod 0755 /opt/diag/bin/* /opt/diag/tools/* \
    && ! (ldd /opt/diag/tools/all_reduce_perf /opt/diag/tools/alltoall_perf /opt/diag/tools/nvbandwidth \
            /opt/diag/tools/gemm_sdc_bench /opt/diag/tools/ib_write_bw /opt/diag/tools/ib_write_lat \
            /opt/diag/tools/stream_omp 2>&1 \
          | grep "not found" | grep -vE "libcuda\.so|libnvidia-ml\.so")

ENV PATH="/opt/diag/bin:/opt/diag/tools:${PATH}" \
    TMPDIR="/tmp" \
    CUDA_CACHE_PATH="/tmp/.nv/ComputeCache" \
    OMPI_MCA_orte_tmpdir_base="/tmp/ompi" \
    OMPI_ALLOW_RUN_AS_ROOT=1 \
    OMPI_ALLOW_RUN_AS_ROOT_CONFIRM=1

WORKDIR /tmp
LABEL org.opencontainers.image.source="https://github.com/scclabs/nodehealth"
LABEL org.opencontainers.image.description="GPU/RDMA/Host active diagnostic benchmark suite for NodeHealth L3 Jobs"
ENTRYPOINT ["/opt/diag/bin/diag-runner.sh"]
