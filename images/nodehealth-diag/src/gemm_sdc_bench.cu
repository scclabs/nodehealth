// Copyright 2026.
// SPDX-License-Identifier: Apache-2.0
//
// gemm_sdc_bench: lightweight multi-GPU concurrent BF16/FP16/FP8 Tensor Core
// GEMM benchmark with deterministic GPU-side bit-exact SDC verification and
// NVML thermal/power throttling monitoring. Outputs NodeHealth JSON metric
// markers.

#include <cublasLt.h>
#include <cublas_v2.h>
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <cuda_fp8.h>
#include <cuda_runtime.h>
#include <nvml.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

class SimpleBarrier {
 public:
  explicit SimpleBarrier(int count) : total_(count), waiting_(0), generation_(0) {}

  void wait() {
    std::unique_lock<std::mutex> lk(mu_);
    int gen = generation_;
    if (++waiting_ == total_) {
      waiting_ = 0;
      generation_++;
      cv_.notify_all();
    } else {
      cv_.wait(lk, [&] { return gen != generation_; });
    }
  }

 private:
  int total_;
  int waiting_;
  int generation_;
  std::mutex mu_;
  std::condition_variable cv_;
};

template <typename T>
__device__ inline T from_float(float v);

template <>
__device__ inline __nv_bfloat16 from_float<__nv_bfloat16>(float v) {
  return __float2bfloat16(v);
}

template <>
__device__ inline __half from_float<__half>(float v) {
  return __float2half(v);
}

template <>
__device__ inline __nv_fp8_e4m3 from_float<__nv_fp8_e4m3>(float v) {
  return __nv_fp8_e4m3(v);
}

template <typename T>
__global__ void init_deterministic_kernel(T* out, size_t n, uint32_t seed) {
  size_t idx = static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x;
  if (idx >= n) return;
  uint32_t x = static_cast<uint32_t>(idx) ^ seed;
  x = x * 1664525u + 1013904223u;
  x ^= (x >> 16);
  float v = (static_cast<float>(x & 0xFFFFu) / 65536.0f - 0.5f) * 0.25f;
  out[idx] = from_float<T>(v);
}

__global__ void check_finite_kernel(const float* buf, size_t n, unsigned long long* err_count) {
  size_t idx = static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x;
  if (idx >= n) return;
  if (!isfinite(buf[idx])) {
    atomicAdd(err_count, 1ULL);
  }
}

__global__ void compare_exact_kernel(const float* a, const float* b, size_t n,
                                     unsigned long long* err_count) {
  size_t idx = static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x;
  if (idx >= n) return;
  float va = a[idx];
  float vb = b[idx];
  if (!isfinite(va) || !isfinite(vb) || __float_as_uint(va) != __float_as_uint(vb)) {
    atomicAdd(err_count, 1ULL);
  }
}

__global__ void flip_one_bit_kernel(float* buf) {
  if (blockIdx.x == 0 && threadIdx.x == 0) {
    uint32_t bits = __float_as_uint(buf[0]);
    bits ^= 0x00000001u;
    buf[0] = __uint_as_float(bits);
  }
}

__global__ void check_finite_bf16_kernel(const __nv_bfloat16* buf, size_t n,
                                         unsigned long long* err_count) {
  size_t idx = static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x;
  if (idx >= n) return;
  if (!isfinite(__bfloat162float(buf[idx]))) {
    atomicAdd(err_count, 1ULL);
  }
}

__global__ void compare_exact_bf16_kernel(const __nv_bfloat16* a, const __nv_bfloat16* b, size_t n,
                                          unsigned long long* err_count) {
  size_t idx = static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x;
  if (idx >= n) return;
  float fa = __bfloat162float(a[idx]);
  float fb = __bfloat162float(b[idx]);
  if (!isfinite(fa) || !isfinite(fb) || __bfloat16_as_ushort(a[idx]) != __bfloat16_as_ushort(b[idx])) {
    atomicAdd(err_count, 1ULL);
  }
}

__global__ void flip_one_bit_bf16_kernel(__nv_bfloat16* buf) {
  if (blockIdx.x == 0 && threadIdx.x == 0) {
    unsigned short bits = __bfloat16_as_ushort(buf[0]);
    bits ^= static_cast<unsigned short>(0x0001u);
    buf[0] = __ushort_as_bfloat16(bits);
  }
}

struct WorkerResult {
  int gpu_id = 0;
  bool ok = false;
  double tflops = 0.0;
  uint64_t iters = 0;
  uint64_t sdc_errors = 0;
  std::string actual_dtype;
  std::string err_msg;
};

void emit_metric(const char* name, double val, const char* unit) {
  if (!std::isfinite(val)) return;
  std::printf("{\"metric\":{\"name\":\"%s\",\"value\":%.3f,\"unit\":\"%s\"}}\n", name, val, unit);
  std::fflush(stdout);
}

void emit_metric_int(const char* name, uint64_t val, const char* unit) {
  std::printf("{\"metric\":{\"name\":\"%s\",\"value\":%llu,\"unit\":\"%s\"}}\n",
              name, static_cast<unsigned long long>(val), unit);
  std::fflush(stdout);
}

template <typename ElemT>
void run_gpu_worker(int gpu_id, int duration_sec, int size, int check_interval, bool inject_sdc,
                    cudaDataType_t elem_type, const char* dtype_label, SimpleBarrier* barrier,
                    WorkerResult* out) {
  out->gpu_id = gpu_id;
  out->actual_dtype = dtype_label;
  cudaError_t ce = cudaSetDevice(gpu_id);
  if (ce != cudaSuccess) {
    out->err_msg = std::string("cudaSetDevice: ") + cudaGetErrorString(ce);
    barrier->wait();
    return;
  }

  cublasHandle_t handle = nullptr;
  cublasStatus_t cs = cublasCreate(&handle);
  if (cs != CUBLAS_STATUS_SUCCESS) {
    out->err_msg = "cublasCreate failed";
    barrier->wait();
    return;
  }
  cublasSetMathMode(handle, CUBLAS_DEFAULT_MATH);

  const size_t elems = static_cast<size_t>(size) * static_cast<size_t>(size);
  ElemT* d_a = nullptr;
  ElemT* d_b = nullptr;
  float* d_golden = nullptr;
  float* d_cur = nullptr;
  unsigned long long* d_err = nullptr;

  auto cleanup = [&]() {
    if (d_a) cudaFree(d_a);
    if (d_b) cudaFree(d_b);
    if (d_golden) cudaFree(d_golden);
    if (d_cur) cudaFree(d_cur);
    if (d_err) cudaFree(d_err);
    if (handle) cublasDestroy(handle);
  };

  if (cudaMalloc(&d_a, elems * sizeof(ElemT)) != cudaSuccess ||
      cudaMalloc(&d_b, elems * sizeof(ElemT)) != cudaSuccess ||
      cudaMalloc(&d_golden, elems * sizeof(float)) != cudaSuccess ||
      cudaMalloc(&d_cur, elems * sizeof(float)) != cudaSuccess ||
      cudaMalloc(&d_err, sizeof(unsigned long long)) != cudaSuccess) {
    out->err_msg = "cudaMalloc failed";
    cleanup();
    barrier->wait();
    return;
  }

  const int threads = 256;
  const int blocks = static_cast<int>((elems + threads - 1) / threads);
  init_deterministic_kernel<ElemT><<<blocks, threads>>>(d_a, elems, 0x12345678u + gpu_id * 17u);
  init_deterministic_kernel<ElemT><<<blocks, threads>>>(d_b, elems, 0x87654321u + gpu_id * 31u);

  const float alpha = 1.0f;
  const float beta = 0.0f;
  auto do_gemm = [&](float* dst) -> cublasStatus_t {
    return cublasGemmEx(handle, CUBLAS_OP_N, CUBLAS_OP_N,
                        size, size, size,
                        &alpha,
                        d_a, elem_type, size,
                        d_b, elem_type, size,
                        &beta,
                        dst, CUDA_R_32F, size,
                        CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT_TENSOR_OP);
  };

  // Warmup + golden reference
  if (do_gemm(d_golden) != CUBLAS_STATUS_SUCCESS || cudaDeviceSynchronize() != cudaSuccess) {
    out->err_msg = "golden GEMM failed";
    cleanup();
    barrier->wait();
    return;
  }

  unsigned long long h_err = 0;
  cudaMemset(d_err, 0, sizeof(unsigned long long));
  check_finite_kernel<<<blocks, threads>>>(d_golden, elems, d_err);
  cudaMemcpy(&h_err, d_err, sizeof(unsigned long long), cudaMemcpyDeviceToHost);
  uint64_t sdc_errors = (h_err > 0) ? 1 : 0;

  // Synchronize all GPUs to peak full-node power draw together.
  barrier->wait();

  const auto t_start = std::chrono::steady_clock::now();
  uint64_t iters = 0;
  while (true) {
    if (do_gemm(d_cur) != CUBLAS_STATUS_SUCCESS) {
      out->err_msg = "cublasGemmEx failed during loop";
      cleanup();
      return;
    }
    iters++;
    if (check_interval > 0 && (iters % static_cast<uint64_t>(check_interval) == 0)) {
      if (inject_sdc && gpu_id == 0 && iters == static_cast<uint64_t>(check_interval)) {
        flip_one_bit_kernel<<<1, 1>>>(d_cur);
      }
      cudaMemset(d_err, 0, sizeof(unsigned long long));
      compare_exact_kernel<<<blocks, threads>>>(d_cur, d_golden, elems, d_err);
      if (cudaMemcpy(&h_err, d_err, sizeof(unsigned long long), cudaMemcpyDeviceToHost) != cudaSuccess) {
        out->err_msg = "cudaMemcpy SDC counter failed";
        cleanup();
        return;
      }
      if (h_err > 0) {
        sdc_errors++;
      }
    }
    if (cudaDeviceSynchronize() != cudaSuccess) {
      out->err_msg = "cudaDeviceSynchronize failed";
      cleanup();
      return;
    }
    const double elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t_start).count();
    if (elapsed >= static_cast<double>(duration_sec)) {
      const double flops = 2.0 * static_cast<double>(size) * static_cast<double>(size) *
                           static_cast<double>(size) * static_cast<double>(iters);
      out->tflops = flops / elapsed / 1e12;
      out->iters = iters;
      out->sdc_errors = sdc_errors;
      out->ok = true;
      break;
    }
  }
  cleanup();
}

void run_fp8_gpu_worker(int gpu_id, int duration_sec, int size, int check_interval, bool inject_sdc,
                        bool fallback_to_bf16, SimpleBarrier* barrier, WorkerResult* out) {
  out->gpu_id = gpu_id;
  out->actual_dtype = "fp8";
  cudaError_t ce = cudaSetDevice(gpu_id);
  if (ce != cudaSuccess) {
    out->err_msg = std::string("cudaSetDevice: ") + cudaGetErrorString(ce);
    barrier->wait();
    return;
  }

  cudaDeviceProp prop{};
  if (cudaGetDeviceProperties(&prop, gpu_id) != cudaSuccess) {
    out->err_msg = "cudaGetDeviceProperties failed";
    barrier->wait();
    return;
  }
  const bool supports_fp8 = (prop.major > 8) || (prop.major == 8 && prop.minor >= 9);
  if (!supports_fp8) {
    if (fallback_to_bf16) {
      std::fprintf(stderr,
                   "[WARN] gpu=%d compute capability %d.%d does not support native FP8; falling back to bf16\n",
                   gpu_id, prop.major, prop.minor);
      run_gpu_worker<__nv_bfloat16>(gpu_id, duration_sec, size, check_interval, inject_sdc,
                                    CUDA_R_16BF, "bf16", barrier, out);
      return;
    }
    out->err_msg = "FP8 requires compute capability >= 8.9";
    barrier->wait();
    return;
  }

  // Align matrix dimension to 16 for FP8 Tensor Core layouts.
  const int aligned_size = ((size + 15) / 16) * 16;
  const size_t elems = static_cast<size_t>(aligned_size) * static_cast<size_t>(aligned_size);

  cublasLtHandle_t lt_handle = nullptr;
  cublasLtMatmulDesc_t op_desc = nullptr;
  cublasLtMatrixLayout_t layout_a = nullptr;
  cublasLtMatrixLayout_t layout_b = nullptr;
  cublasLtMatrixLayout_t layout_d = nullptr;
  cublasLtMatmulPreference_t pref = nullptr;

  __nv_fp8_e4m3* d_a = nullptr;
  __nv_fp8_e4m3* d_b = nullptr;
  __nv_bfloat16* d_golden = nullptr;
  __nv_bfloat16* d_cur = nullptr;
  float* d_a_scale = nullptr;
  float* d_b_scale = nullptr;
  void* d_workspace = nullptr;
  unsigned long long* d_err = nullptr;

  auto cleanup = [&]() {
    if (d_workspace) cudaFree(d_workspace);
    if (d_a) cudaFree(d_a);
    if (d_b) cudaFree(d_b);
    if (d_golden) cudaFree(d_golden);
    if (d_cur) cudaFree(d_cur);
    if (d_a_scale) cudaFree(d_a_scale);
    if (d_b_scale) cudaFree(d_b_scale);
    if (d_err) cudaFree(d_err);
    if (pref) cublasLtMatmulPreferenceDestroy(pref);
    if (layout_a) cublasLtMatrixLayoutDestroy(layout_a);
    if (layout_b) cublasLtMatrixLayoutDestroy(layout_b);
    if (layout_d) cublasLtMatrixLayoutDestroy(layout_d);
    if (op_desc) cublasLtMatmulDescDestroy(op_desc);
    if (lt_handle) cublasLtDestroy(lt_handle);
  };

  if (cublasLtCreate(&lt_handle) != CUBLAS_STATUS_SUCCESS) {
    out->err_msg = "cublasLtCreate failed";
    cleanup();
    barrier->wait();
    return;
  }

  if (cudaMalloc(&d_a, elems * sizeof(__nv_fp8_e4m3)) != cudaSuccess ||
      cudaMalloc(&d_b, elems * sizeof(__nv_fp8_e4m3)) != cudaSuccess ||
      cudaMalloc(&d_golden, elems * sizeof(__nv_bfloat16)) != cudaSuccess ||
      cudaMalloc(&d_cur, elems * sizeof(__nv_bfloat16)) != cudaSuccess ||
      cudaMalloc(&d_a_scale, sizeof(float)) != cudaSuccess ||
      cudaMalloc(&d_b_scale, sizeof(float)) != cudaSuccess ||
      cudaMalloc(&d_err, sizeof(unsigned long long)) != cudaSuccess) {
    out->err_msg = "cudaMalloc failed for FP8 buffers";
    cleanup();
    barrier->wait();
    return;
  }

  const float h_scale = 1.0f;
  if (cudaMemcpy(d_a_scale, &h_scale, sizeof(float), cudaMemcpyHostToDevice) != cudaSuccess ||
      cudaMemcpy(d_b_scale, &h_scale, sizeof(float), cudaMemcpyHostToDevice) != cudaSuccess) {
    out->err_msg = "cudaMemcpy failed for FP8 scales";
    cleanup();
    barrier->wait();
    return;
  }

  const int threads = 256;
  const int blocks = static_cast<int>((elems + threads - 1) / threads);
  init_deterministic_kernel<__nv_fp8_e4m3><<<blocks, threads>>>(d_a, elems, 0x12345678u + gpu_id * 17u);
  init_deterministic_kernel<__nv_fp8_e4m3><<<blocks, threads>>>(d_b, elems, 0x87654321u + gpu_id * 31u);

  // TN layout (TRANSA=T, TRANSB=N) with BF16 output is natively supported on
  // Ada (SM89), Hopper (SM90), and Blackwell (SM120) FP8 Tensor Cores.
  cublasOperation_t trans_a = CUBLAS_OP_T;
  cublasOperation_t trans_b = CUBLAS_OP_N;
  const size_t max_workspace = 32ULL * 1024ULL * 1024ULL;
  cublasLtMatmulHeuristicResult_t heuristic{};
  int returned_results = 0;

  if (cublasLtMatmulDescCreate(&op_desc, CUBLAS_COMPUTE_32F, CUDA_R_32F) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulDescSetAttribute(op_desc, CUBLASLT_MATMUL_DESC_TRANSA, &trans_a, sizeof(trans_a)) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulDescSetAttribute(op_desc, CUBLASLT_MATMUL_DESC_TRANSB, &trans_b, sizeof(trans_b)) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulDescSetAttribute(op_desc, CUBLASLT_MATMUL_DESC_A_SCALE_POINTER, &d_a_scale, sizeof(d_a_scale)) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulDescSetAttribute(op_desc, CUBLASLT_MATMUL_DESC_B_SCALE_POINTER, &d_b_scale, sizeof(d_b_scale)) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatrixLayoutCreate(&layout_a, CUDA_R_8F_E4M3, aligned_size, aligned_size, aligned_size) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatrixLayoutCreate(&layout_b, CUDA_R_8F_E4M3, aligned_size, aligned_size, aligned_size) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatrixLayoutCreate(&layout_d, CUDA_R_16BF, aligned_size, aligned_size, aligned_size) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulPreferenceCreate(&pref) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MAX_WORKSPACE_BYTES, &max_workspace, sizeof(max_workspace)) != CUBLAS_STATUS_SUCCESS ||
      cublasLtMatmulAlgoGetHeuristic(lt_handle, op_desc, layout_a, layout_b, layout_d, layout_d, pref, 1, &heuristic, &returned_results) != CUBLAS_STATUS_SUCCESS ||
      returned_results == 0) {
    out->err_msg = "cublasLt FP8 heuristic initialization failed";
    cleanup();
    barrier->wait();
    return;
  }

  size_t ws_size = heuristic.workspaceSize;
  if (ws_size > 0 && cudaMalloc(&d_workspace, ws_size) != cudaSuccess) {
    out->err_msg = "cudaMalloc failed for FP8 workspace";
    cleanup();
    barrier->wait();
    return;
  }

  const float alpha = 1.0f;
  const float beta = 0.0f;
  auto do_gemm = [&](__nv_bfloat16* dst) -> cublasStatus_t {
    return cublasLtMatmul(lt_handle, op_desc,
                          &alpha, d_a, layout_a,
                          d_b, layout_b,
                          &beta, dst, layout_d,
                          dst, layout_d,
                          &heuristic.algo,
                          d_workspace, ws_size,
                          0);
  };

  if (do_gemm(d_golden) != CUBLAS_STATUS_SUCCESS || cudaDeviceSynchronize() != cudaSuccess) {
    out->err_msg = "FP8 golden GEMM failed";
    cleanup();
    barrier->wait();
    return;
  }

  unsigned long long h_err = 0;
  cudaMemset(d_err, 0, sizeof(unsigned long long));
  check_finite_bf16_kernel<<<blocks, threads>>>(d_golden, elems, d_err);
  cudaMemcpy(&h_err, d_err, sizeof(unsigned long long), cudaMemcpyDeviceToHost);
  uint64_t sdc_errors = (h_err > 0) ? 1 : 0;

  barrier->wait();

  const auto t_start = std::chrono::steady_clock::now();
  uint64_t iters = 0;
  while (true) {
    if (do_gemm(d_cur) != CUBLAS_STATUS_SUCCESS) {
      out->err_msg = "cublasLtMatmul FP8 failed during loop";
      cleanup();
      return;
    }
    iters++;
    if (check_interval > 0 && (iters % static_cast<uint64_t>(check_interval) == 0)) {
      if (inject_sdc && gpu_id == 0 && iters == static_cast<uint64_t>(check_interval)) {
        flip_one_bit_bf16_kernel<<<1, 1>>>(d_cur);
      }
      cudaMemset(d_err, 0, sizeof(unsigned long long));
      compare_exact_bf16_kernel<<<blocks, threads>>>(d_cur, d_golden, elems, d_err);
      if (cudaMemcpy(&h_err, d_err, sizeof(unsigned long long), cudaMemcpyDeviceToHost) != cudaSuccess) {
        out->err_msg = "cudaMemcpy FP8 SDC counter failed";
        cleanup();
        return;
      }
      if (h_err > 0) {
        sdc_errors++;
      }
    }
    if (cudaDeviceSynchronize() != cudaSuccess) {
      out->err_msg = "cudaDeviceSynchronize failed during FP8 loop";
      cleanup();
      return;
    }
    const double elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - t_start).count();
    if (elapsed >= static_cast<double>(duration_sec)) {
      const double flops = 2.0 * static_cast<double>(aligned_size) * static_cast<double>(aligned_size) *
                           static_cast<double>(aligned_size) * static_cast<double>(iters);
      out->tflops = flops / elapsed / 1e12;
      out->iters = iters;
      out->sdc_errors = sdc_errors;
      out->ok = true;
      break;
    }
  }
  cleanup();
}

}  // namespace

int main(int argc, char** argv) {
  int duration_sec = 25;
  int size = 8192;
  int check_interval = 10;
  std::string dtype = "bf16";
  bool inject_sdc = false;
  bool fp8_fallback = true;

  if (const char* env_fb = std::getenv("GEMM_FP8_FALLBACK")) {
    if (std::strcmp(env_fb, "strict") == 0 || std::strcmp(env_fb, "false") == 0) {
      fp8_fallback = false;
    }
  }

  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--duration") == 0 && i + 1 < argc) {
      duration_sec = std::max(1, std::atoi(argv[++i]));
    } else if (std::strcmp(argv[i], "--size") == 0 && i + 1 < argc) {
      size = std::max(512, std::atoi(argv[++i]));
    } else if (std::strcmp(argv[i], "--dtype") == 0 && i + 1 < argc) {
      dtype = argv[++i];
    } else if (std::strcmp(argv[i], "--check-interval") == 0 && i + 1 < argc) {
      check_interval = std::max(0, std::atoi(argv[++i]));
    } else if (std::strcmp(argv[i], "--inject-sdc") == 0) {
      inject_sdc = true;
    } else if (std::strcmp(argv[i], "--strict-fp8") == 0) {
      fp8_fallback = false;
    }
  }

  int ngpu = 0;
  if (cudaGetDeviceCount(&ngpu) != cudaSuccess || ngpu <= 0) {
    std::fprintf(stderr, "[WARN] No CUDA GPUs detected\n");
    emit_metric("gemm_min_tflops", 0.0, "TFLOPS");
    emit_metric("gemm_skew_pct", 100.0, "pct");
    emit_metric_int("gemm_sdc_errors", 1, "count");
    return 0;
  }

  bool nvml_ok = (nvmlInit_v2() == NVML_SUCCESS);
  std::vector<nvmlDevice_t> nvml_handles;
  if (nvml_ok) {
    unsigned int nvml_cnt = 0;
    if (nvmlDeviceGetCount_v2(&nvml_cnt) == NVML_SUCCESS) {
      for (unsigned int i = 0; i < nvml_cnt; ++i) {
        nvmlDevice_t h = nullptr;
        if (nvmlDeviceGetHandleByIndex_v2(i, &h) == NVML_SUCCESS) {
          nvml_handles.push_back(h);
        }
      }
    }
  }

  SimpleBarrier barrier(ngpu);
  std::vector<WorkerResult> results(ngpu);
  std::atomic<int> finished{0};
  std::vector<std::thread> workers;
  workers.reserve(ngpu);

  for (int g = 0; g < ngpu; ++g) {
    workers.emplace_back([&, g]() {
      if (dtype == "fp8") {
        run_fp8_gpu_worker(g, duration_sec, size, check_interval, inject_sdc,
                           fp8_fallback, &barrier, &results[g]);
      } else if (dtype == "fp16") {
        run_gpu_worker<__half>(g, duration_sec, size, check_interval, inject_sdc,
                               CUDA_R_16F, "fp16", &barrier, &results[g]);
      } else {
        run_gpu_worker<__nv_bfloat16>(g, duration_sec, size, check_interval, inject_sdc,
                                      CUDA_R_16BF, "bf16", &barrier, &results[g]);
      }
      finished.fetch_add(1);
    });
  }

  unsigned int max_temp_c = 0;
  std::set<unsigned int> throttled_gpus;
  const unsigned long long throttle_mask =
      nvmlClocksThrottleReasonHwThermalSlowdown |
      nvmlClocksThrottleReasonSwThermalSlowdown |
      nvmlClocksThrottleReasonHwPowerBrakeSlowdown;

  while (finished.load() < ngpu) {
    if (nvml_ok) {
      for (unsigned int i = 0; i < nvml_handles.size(); ++i) {
        unsigned int t = 0;
        if (nvmlDeviceGetTemperature(nvml_handles[i], NVML_TEMPERATURE_GPU, &t) == NVML_SUCCESS) {
          max_temp_c = std::max(max_temp_c, t);
        }
        unsigned long long reasons = 0;
        if (nvmlDeviceGetCurrentClocksThrottleReasons(nvml_handles[i], &reasons) == NVML_SUCCESS) {
          if ((reasons & throttle_mask) != 0ULL) {
            throttled_gpus.insert(i);
          }
        }
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
  }

  for (auto& th : workers) {
    th.join();
  }
  if (nvml_ok) {
    nvmlShutdown();
  }

  double min_tf = 1e18;
  double max_tf = 0.0;
  uint64_t total_sdc = 0;
  int ok_count = 0;
  for (const auto& r : results) {
    if (!r.ok) {
      std::fprintf(stderr, "[WARN] gpu=%d gemm worker failed: %s\n", r.gpu_id, r.err_msg.c_str());
      continue;
    }
    ok_count++;
    min_tf = std::min(min_tf, r.tflops);
    max_tf = std::max(max_tf, r.tflops);
    total_sdc += r.sdc_errors;
    std::fprintf(stderr, "[INFO] gpu=%d dtype=%s size=%d iters=%llu tflops=%.2f sdc_errors=%llu\n",
                 r.gpu_id, r.actual_dtype.c_str(), size,
                 static_cast<unsigned long long>(r.iters), r.tflops,
                 static_cast<unsigned long long>(r.sdc_errors));
  }

  if (ok_count != ngpu) {
    emit_metric("gemm_min_tflops", 0.0, "TFLOPS");
    emit_metric("gemm_skew_pct", 100.0, "pct");
    emit_metric_int("gemm_sdc_errors", std::max<uint64_t>(1, total_sdc), "count");
    emit_metric("gpu_max_temp_c", static_cast<double>(max_temp_c), "C");
    emit_metric_int("gpu_thermal_throttle_count", throttled_gpus.size(), "count");
    return 0;
  }

  double skew_pct = (max_tf > 0.0) ? ((max_tf - min_tf) / max_tf * 100.0) : 100.0;
  emit_metric("gemm_min_tflops", min_tf, "TFLOPS");
  emit_metric("gemm_skew_pct", skew_pct, "pct");
  emit_metric_int("gemm_sdc_errors", total_sdc, "count");
  emit_metric("gpu_max_temp_c", static_cast<double>(max_temp_c), "C");
  emit_metric_int("gpu_thermal_throttle_count", throttled_gpus.size(), "count");
  return 0;
}
