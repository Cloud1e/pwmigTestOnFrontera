#!/bin/bash

# --- 用户配置 ---
# !! 重要 !!
# 如果你的 mspass_tutorial.sh 文件不在这个脚本所在的目录，
# 或者不在你的 $PATH 环境变量中，请在这里提供它的【绝对路径】或【相对路径】。
# 例如:
# SBATCH_SCRIPT_PATH="/home/your_username/project/mspass_tutorial.sh" # 绝对路径示例
# SBATCH_SCRIPT_PATH="./subfolder/mspass_tutorial.sh" # 相对路径示例
SBATCH_SCRIPT_PATH="mspass_tutorial.sh" # 默认假设在同目录或 PATH 中
# --- 用户配置结束 ---

echo "脚本已启动。将每隔2小时运行一次scancel和sbatch命令。"
echo "你可以按 Ctrl+C 来停止这个脚本（如果它在前台运行）。"
echo "-----------------------------------------------------"

# 无限循环
while true; do
    # 获取当前时间，方便查看日志或输出
    CURRENT_TIME=$(date "+%Y-%m-%d %H:%M:%S")
    echo "[$CURRENT_TIME] 开始执行任务..."

    # 获取当前用户名，如果 $USER 变量未设置，则使用 whoami 命令的输出
    USER_TO_USE=${USER:-$(whoami)}

    # 1. 执行 scancel 命令 (取消用户之前的作业)
    #    使用 & 使其在后台运行，不阻塞后续命令
    echo "  [$CURRENT_TIME] 正在运行: scancel -u \"$USER_TO_USE\" &"
    scancel -u "$USER_TO_USE" &

    # （可选）短暂等待，确保scancel有足够时间执行，但通常scancel很快
    # sleep 1

    # 2. 执行 sbatch 命令 (提交新的作业脚本)
    echo "  [$CURRENT_TIME] 正在运行: sbatch \"$SBATCH_SCRIPT_PATH\""
    sbatch "$SBATCH_SCRIPT_PATH"
    
    # 获取sbatch的退出状态
    SBATCH_EXIT_CODE=$?
    if [ $SBATCH_EXIT_CODE -eq 0 ]; then
        echo "  [$CURRENT_TIME] sbatch 命令已成功提交。"
    else
        echo "  [$CURRENT_TIME] sbatch 命令提交失败，退出码: $SBATCH_EXIT_CODE"
    fi

    echo "[$CURRENT_TIME] 本轮任务执行完毕。将在2小时后再次运行。"
    echo "-----------------------------------------------------"
    
    # 等待2小时
    # '2h' 表示2小时。也可以用秒来表示，例如 7200 秒 (2 * 60 * 60)
    sleep 2h
done