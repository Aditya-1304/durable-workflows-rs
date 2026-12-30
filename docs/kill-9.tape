Output kill-9.gif
Output kill-9.mp4

Require shop
Require durablegres

Set Shell bash
Set FontFamily "JetBrains Mono"
Set FontSize 26
Set Width 1280
Set Height 900
Set Padding 28
Set Margin 24
Set MarginFill "#89b4fa"
Set BorderRadius 12
Set WindowBar Colorful
Set Theme "Catppuccin Mocha"
Set TypingSpeed 32ms
Set Framerate 30

Hide
Sleep 300ms
Type "PS1='\[\e[1;32m\]❯\[\e[0m\] '; clear"
Enter
Sleep 300ms
Show

Type "shop order keyboard"
Enter
Sleep 900ms
Type "# kill -9 the worker right after it charges the card"
Enter
Type "shop worker & sleep 3; kill -9 $!; wait"
Sleep 400ms
Enter
Wait+Screen@15s /Killed/
Sleep 1500ms
Type "durablegres list"
Enter
Sleep 3s

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# start a new worker and watch the order recover"
Enter
Type "shop worker > worker.log & durablegres show last --watch"
Sleep 400ms
Enter
Wait+Screen@30s /SUCCESS/
Sleep 3500ms

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# the new worker never charged the card again"
Enter
Type "cat worker.log"
Enter
Sleep 4500ms

Hide
Sleep 300ms
Type "kill %1"
Enter
Sleep 500ms
