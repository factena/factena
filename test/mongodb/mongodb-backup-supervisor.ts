// Linux x86_64 pidfd syscalls bind signals to the forked child, not a recycled PID.
export const supervisor = String.raw`
use strict; use warnings; use POSIX qw(:sys_wait_h); use IO::Handle;
$| = 1;
use Config; die "unsupported architecture\n" unless $Config{archname} =~ /^x86_64/;
my $p = fork(); die "fork: $!\n" unless defined $p;
if (!$p) { exec 'mongodump', '--uri=mongodb://localhost:27017/?directConnection=true', '--oplog', '--numParallelCollections=1', '--archive=/tmp/full.archive'; die "exec: $!\n"; }
my $fd = syscall(434, $p, 0);
if ($fd < 0) { my $reason = "$!"; waitpid($p, 0); die "pidfd_open: $reason\n"; }
my ($start, $stopped);
sub identity {
  open my $f, '<', "/proc/$p/stat" or die "stat: $!\n"; my $stat = <$f>; close $f;
  $stat =~ /^\d+ \(.*\) (.*)$/ or die "bad stat\n"; my @v = split / /, $1;
  my $exe = readlink "/proc/$p/exe" // '';
  open my $c, '<', "/proc/$p/cmdline" or die "cmdline: $!\n"; local $/; my $cmd = <$c>; close $c;
  die "wrong child identity\n" unless $v[1] == $$ && $exe =~ m{/mongodump$} && $cmd =~ /^mongodump\0/;
  $start //= $v[19]; die "child identity changed\n" unless $start eq $v[19];
  return $v[0];
}
sub send_signal { my ($sig) = @_; syscall(424, $fd, $sig, 0, 0) == 0 or die "pidfd signal $sig: $!\n"; }
my ($error, $waiting); eval {
  while (my $line = <STDIN>) {
    chomp $line;
    if ($line eq 'stop') { identity(); send_signal(19); $stopped = 1;
      my $state; for (1..100) { $state = identity(); last if $state eq 'T'; select undef, undef, undef, 0.01; }
      die "child did not stop\n" unless $state eq 'T' && -s '/tmp/full.archive'; print "STOPPED\n";
    } elsif ($line eq 'check') { die "not stopped\n" unless $stopped && identity() eq 'T'; print "CHECKED\n";
    } elsif ($line eq 'resume') { die "not stopped\n" unless $stopped && identity() eq 'T'; send_signal(18); $stopped = 0; print "RESUMED\n";
    } elsif ($line eq 'wait') { $waiting = 1; last; } else { die "bad command\n"; }
  }
}; $error = $@;
if ($stopped) { eval { die "not stopped\n" unless identity() eq 'T'; send_signal(18); $stopped = 0; }; $error .= $@ if $@; }
if ($error || !$waiting) { syscall(424, $fd, 9, 0, 0); }
waitpid($p, 0); my $status = $?;
die $error if $error; exit($status == 0 ? 0 : 1);
`;
