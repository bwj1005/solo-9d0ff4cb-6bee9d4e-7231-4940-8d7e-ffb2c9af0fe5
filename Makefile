.PHONY: build-elf run test verify cli-both docker-up docker-down clean review-as-is review-steady verify-review

CC ?= gcc

build-elf: ## 编译随服务交付的 Linux ELF 样例
	bash scripts/build_sample.sh $(CC)

run: build-elf ## 本地启动诊断 API（127.0.0.1:8080）
	python3 -m service.server --host 127.0.0.1 --port 8080

test: ## 运行端到端测试（会真实跑 ELF 两轮 + 多批复核）
	python3 -m unittest discover -s tests -v

verify: build-elf ## 一键全量验证：单测 + CLI + HTTP + 单核 + 多批复核
	bash scripts/verify.sh

cli: build-elf ## CLI 跑两种换核模式并输出 JSON
	python3 -m service.cli --mode both

review-as-is: ## 多批复核·原样试跑（10/5，48MiB 复现首个失败批号）
	python3 -m service.review_cli --profile as_is

review-steady: ## 多批复核·稳态试跑（30/150，8 批和值齐全）
	python3 -m service.review_cli --profile steady

verify-review: ## 对已启动的服务跑多批复核 HTTP 全流程校验
	python3 scripts/verify_review_api.py --base-url $(or $(BASE_URL),http://127.0.0.1:8080)

docker-up: ## Docker Compose 构建并启动
	docker compose up --build

docker-down: ## 停止并移除 Compose 服务
	docker compose down

clean:
	rm -rf service/__pycache__ tests/__pycache__
	find . -name '*.pyc' -delete
