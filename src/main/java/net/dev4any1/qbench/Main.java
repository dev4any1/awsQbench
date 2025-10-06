package net.dev4any1.qbench;

public class Main {
	public static void main(String[] args) throws InterruptedException {
		int first = 0;
		int last = 0;
		if (args.length >= 1) {
			first = Integer.parseInt(args[0]);
			last = args.length >= 2 ? Integer.parseInt(args[1]) : first;
		} else {
			last = AWSTest.getTestCount();
		}
		AWSTest.run(first, last);
	}
}