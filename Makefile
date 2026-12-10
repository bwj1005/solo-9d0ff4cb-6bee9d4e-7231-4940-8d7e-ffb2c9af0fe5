.PHONY: build-elf run test verify cli-both docker-up docker-down clean

CC ?= gcc

build-elf: ## 编译随服务交付的 Linux ELF 样例
	bash scripts/build_sample.sh $(CC)

run: build-elf ## 本地启动诊断 API（127.0.0.1:8080）
	python3 -m service.server --host 127.0.0.1 --port 8080

test: ## 运行端到端测试（会真实跑 ELF 两轮）
	python3 -m unittest discover -s tests -v

verify: build-elf ## 一键全量验证：单测 + CLI + HTTP + 单核无法试跑
	bash scripts/verify.sh

cli: build-elf ## CLI 跑两种模式并输出 JSON
	python3 -m service.cli --mode both

docker-up: ## Docker Compose 构建并启动
	docker compose up --build

docker-down: ## 停止并移除 Compose 服务
	docker compose down

clean:
	rm -rf service/__pycache__ tests/__pycache__
	find . -name '*.pyc' -delete
