package TFIDF;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

//IMPORTANT: make sure you understand ALL code and can EXPLAIN it
//IMPORTANT: make sure you understand the role of EACH class
public class WikiArticle {
	  private String headerText, bodyText, title, docID;
	  
	  private int ngramCount; 
	  
	  public WikiArticle(String rawText, int ngramCount) {
		this.ngramCount = ngramCount;
		Pattern pattern = Pattern.compile("^(.*?)<====>(\\d+)<====>(.*$)");
		Matcher matcher = pattern.matcher(rawText);
		if(matcher.find()){
			title = matcher.group(1).trim();
			docID = matcher.group(2).trim();
			bodyText = matcher.group(3).trim();
		} else {
			title = "";
			docID = "";
			bodyText = "";
		}

		bodyText = formatWiki(bodyText);

		
	  }

	  public String getTitle() {
		  return title;
	  }

	  public String getDocID() {
		  return docID;
	  }


	  public String getWikiBody() {
		  return bodyText;
	  }
	  

	  private String formatWiki(String articleText) {
		 
			// #TODO#: Format book text for unigram
			// Hint: Consider case, punctuation, and special characters
			String unigramFormat = articleText.toLowerCase().replaceAll("(?<![a-z0-9])-|-(?![a-z0-9])", " ").replaceAll("[^a-zA-Z0-9\\s-]", " ").replaceAll("\\s+", " ").trim();
			return unigramFormat;
		
	  }
}
