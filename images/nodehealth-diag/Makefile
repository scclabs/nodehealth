DIAG_IMG ?= ghcr.io/scclabs/nodehealth-diag:latest
CUDA_DEVEL_IMAGE ?= nvcr.io/nvidia/cuda:12.9.1-devel-ubuntu22.04
CUDA_RUNTIME_IMAGE ?= nvcr.io/nvidia/cuda:12.9.1-base-ubuntu22.04
CUDA_ARCHS ?= 80;89;90;120
BUILD_NCCL_TESTS ?= true
PLATFORM ?= linux/amd64

.PHONY: build push test-scripts

build:
	docker buildx build --platform $(PLATFORM) --load \
		--build-arg CUDA_DEVEL_IMAGE=$(CUDA_DEVEL_IMAGE) \
		--build-arg CUDA_RUNTIME_IMAGE=$(CUDA_RUNTIME_IMAGE) \
		--build-arg CUDA_ARCHS="$(CUDA_ARCHS)" \
		--build-arg BUILD_NCCL_TESTS=$(BUILD_NCCL_TESTS) \
		-t $(DIAG_IMG) .

push:
	docker buildx build --platform $(PLATFORM) --push \
		--build-arg CUDA_DEVEL_IMAGE=$(CUDA_DEVEL_IMAGE) \
		--build-arg CUDA_RUNTIME_IMAGE=$(CUDA_RUNTIME_IMAGE) \
		--build-arg CUDA_ARCHS="$(CUDA_ARCHS)" \
		--build-arg BUILD_NCCL_TESTS=$(BUILD_NCCL_TESTS) \
		-t $(DIAG_IMG) .

test-scripts:
	bash -n bin/*.sh
	./test_scripts.sh
